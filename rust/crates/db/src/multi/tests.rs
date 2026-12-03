use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_crypt::{LocalKeyService, StorageDomain};
use rtdb_store::MemoryStore;
use rtdb_tx::transact::{Cell as TxCell, Op, Row, Window};
use rtdb_types::{EntityId, StructFields, TableRef, Value, rtdb_v1::At};
use sha2::{Digest, Sha256};

use super::*;
use crate::{DomainOptions, DomainStorage, ForkCut};

/// Signs the intervals `(lower, upper)` the test queued, in order, repeating the last, over the challenge it is asked.
#[derive(Default)]
struct Stamps(std::sync::Mutex<std::collections::VecDeque<(Timestamp, Timestamp)>>);

impl Stamps {
    fn sign(&self, intervals: &[(i64, i64)]) {
        *self.0.lock().unwrap() = intervals.iter().map(|&(lower, upper)| (Timestamp(lower), Timestamp(upper))).collect();
    }
}

#[async_trait::async_trait]
impl crate::StampSource for Stamps {
    async fn stamp(&self, challenge: [u8; 32]) -> Result<crate::SignedTime> {
        let mut queued = self.0.lock().unwrap();
        let (lower, upper) = if queued.len() > 1 { queued.pop_front() } else { queued.front().copied() }
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.clock/unavailable", "No signed time"))?;
        Ok(crate::SignedTime { challenge, lower, upper })
    }
}

/// Every `forced_unreadable` call, and every `copy_retained` call, in order.
#[derive(Default)]
struct ForcedUnreadable(std::sync::Mutex<Vec<(Uuid, u64, Vec<Uuid>)>>, std::sync::Mutex<Vec<(Uuid, String, Uuid, crate::CopyRetention)>>);

impl crate::ErasureObserver for ForcedUnreadable {
    fn forced_unreadable(&self, database: Uuid, generation: u64, incarnations: &[Uuid]) {
        self.0.lock().unwrap().push((database, generation, incarnations.to_vec()));
    }

    fn copy_retained(&self, eraser: Uuid, object: &str, holder: Uuid, retention: crate::CopyRetention) {
        self.1.lock().unwrap().push((eraser, object.to_owned(), holder, retention));
    }
}

impl ForcedUnreadable {
    fn calls(&self) -> Vec<(Uuid, u64, Vec<Uuid>)> { self.0.lock().unwrap().clone() }

    fn retained(&self) -> Vec<(Uuid, String, Uuid, crate::CopyRetention)> { self.1.lock().unwrap().clone() }
}

/// One cell: a head register, a domain store and key service, and a clock the test moves.
struct Cell {
    forced: Arc<ForcedUnreadable>,
    stamps: Arc<Stamps>,
    logs: crate::LogCell,
    store: Arc<MemoryStore>,
    time: Arc<AtomicI64>,
    storage: DomainStorage,
}

impl Cell {
    fn new() -> Self {
        Self::with_limits(Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 })
    }

    fn with_limits(limits: Limits) -> Self {
        Self::with_fold_meta_limits(limits, rtdb_index::fold_meta::FoldMetaLimits::default())
    }

    fn with_fold_meta_limits(limits: Limits, fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits) -> Self {
        Self::with_options(limits, fold_meta_limits, Duration::from_secs(60))
    }

    /// A cell whose retired generations outlast their retirement deadline by `grace`.
    fn with_retired_generation_grace(grace: Duration) -> Self {
        Self::with_options(Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_index::fold_meta::FoldMetaLimits::default(), grace)
    }

    fn with_options(limits: Limits, fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits, grace: Duration) -> Self {
        Self::with_secrets(limits, fold_meta_limits, grace, Arc::new(rtdb_types::TestLineageSecret))
    }

    /// A cell whose databases read their lineage secrets from `secrets`.
    fn with_lineage_secrets(secrets: Arc<dyn rtdb_types::LineageSecrets>) -> Self {
        Self::with_secrets(Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 },
            rtdb_index::fold_meta::FoldMetaLimits::default(), Duration::from_secs(60), secrets)
    }

    fn with_secrets(
        limits: Limits, fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits, grace: Duration,
        lineage_secrets: Arc<dyn rtdb_types::LineageSecrets>,
    ) -> Self {
        let store = Arc::new(MemoryStore::default());
        let time = Arc::new(AtomicI64::new(10));
        let clock = Arc::clone(&time);
        let stamps = Arc::new(Stamps::default());
        let forced = Arc::new(ForcedUnreadable::default());
        let memory = rtdb_types::MemoryBudget::new(64 << 20);
        let options = DomainOptions {
            drift_micros: 5,
            limits,
            fold_meta_limits,
            flush_max_age: Duration::ZERO,
            cache_bytes: 1 << 20,
            memory,
            buffer_bytes: 1 << 20,
            clock: Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
            disposal_pace: Duration::from_secs(60),
            notice_cadence: Duration::from_secs(60),
            retired_generation_grace: grace,
            artefact_kinds: vec![Arc::new(rtdb_maintenance::EntityHistoryArtefacts)],
            erasure_observer: Some(forced.clone()),
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets,
        };
        let early = DomainOptions { retired_generation_grace: Duration::from_secs(59), ..options.clone() };
        assert_eq!(DomainStorage::new(StorageDomain::new("test").unwrap(), store.clone(), Arc::new(LocalKeyService::default()), early)
            .err().map(|error| error.code), Some("rtdb.multi/retired-generation-grace".into()),
            "a retired generation must outlast the unleased read window");
        let storage = DomainStorage::new(StorageDomain::new("test").unwrap(), store.clone(),
            Arc::new(LocalKeyService::default()), options).unwrap().with_stamps(stamps.clone());
        let logs = crate::LogCell::new(storage.clone(), store.clone());
        logs.log().set_limits(Some(LIMITS));
        // The keepers witness the cell's time, so timed and funded writes are decided where the test puts the clock.
        logs.log().set_time(time.load(Ordering::SeqCst));
        Self { forced, stamps, logs, store, time, storage }
    }

    /// Creates `inc` born `Cold` on the empty root.
    async fn create(&self, inc: Uuid) {
        self.logs.create(inc).await.unwrap();
    }

    /// Creates `CHILD` parked on a fork of `parent`'s root announced through `at` with top-page digest `root`.
    async fn child(&self, parent: Uuid, at: u64, root: [u8; 32]) {
        self.child_for(CHILD, parent, at, root).await;
    }

    async fn child_for(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32]) {
        self.logs.bear_fork(child, parent, at, root, ForkCut::Head, crate::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    /// Creates `child` parked on `parent`'s root read as of `cap`.
    async fn capped_child(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cap: Timestamp) {
        self.logs.bear_fork(child, parent, at, root, ForkCut::AsOf(cap), crate::DEFAULT_HISTORY_WINDOW).await.unwrap();
    }

    /// Node `node`'s writer of `inc`: it wakes `inc`, or fails it over from the writer that holds it.
    async fn writer(&self, inc: Uuid, node: u8) -> MultiDatabase {
        self.logs.writer(inc, node).await.unwrap()
    }

    async fn reader(&self, inc: Uuid) -> MultiDatabase {
        self.logs.reader(inc).await.unwrap()
    }

    /// The position `inc`'s log has committed.
    async fn committed(&self, inc: Uuid) -> Lsn {
        self.logs.committed(inc).await.unwrap()
    }

    fn at(&self, micros: i64) {
        self.time.store(micros, Ordering::SeqCst);
        self.logs.log().set_time(micros);
    }
}

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);

/// Collects each database the tests name, one at a time, as the events a deployment wires do.
async fn collect_all(cell: &Cell) -> crate::Collected {
    let mut collected = crate::Collected::default();
    for db in [DATABASE, CHILD, SIBLING, OTHER] {
        let pass = cell.storage.collect_db(db).await.unwrap();
        collected.deleted += pass.deleted;
        collected.pending += pass.pending;
    }
    collected
}

use rtdb_storage::reclaim::test_grants::condemn;

#[tokio::test]
async fn rotation_moves_writes_to_the_next_generation_and_a_grant_destroys_the_old_one_after_its_deadline() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    let receipt = writer.rotate_keys().await.unwrap();
    assert_eq!((receipt.generation, writer.state().generation), (2, 2));
    let (old, keys) = (writer.stream.keys.name(1), writer.stream.keys.clone());
    assert_eq!(writer.destroy_retired_generation(&condemn(old)).await.unwrap_err().code, "rtdb/key-rotation-pending",
        "the re-announced root still names the old generation");

    for key in [2, 3] {
        writer.transact(&put(key, key, "after")).await.unwrap();
        writer.retained_root(None).await.unwrap();
    }
    cell.at(receipt.unreadable_by.0 - 1);
    assert_eq!(writer.destroy_retired_generation(&condemn(old)).await.unwrap_err().code, "rtdb.store/key-retirement-early");
    cell.at(receipt.unreadable_by.0);
    assert_eq!(writer.destroy_retired_generation(&condemn(keys.name(2))).await.unwrap_err().code, "rtdb.store/key-grant");
    assert_eq!(writer.destroy_retired_generation(&condemn(old)).await.unwrap_err().code, "rtdb/key-rotation-pending",
        "the files and pages written before the rotation are still sealed under the old generation");
    assert!(!keys.destroyed(1).await.unwrap());
    assert!(writer.tx_status(&[1; 16]).await.is_ok());

    let writer = writer.with_row_custody().unwrap();
    assert!(writer.write_features().contains(&rtdb_tx::transact::ROW_CUSTODY));
}

#[tokio::test]
async fn a_batch_over_the_unannounced_budget_is_refused_with_no_journal_record() {
    let cell = Cell::with_limits(Limits { unannounced_bytes: 1, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.stream.head().await.unwrap();

    let refused = writer.transact(&put(1, 1, "too big")).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/overloaded-unannounced-bytes");
    assert_eq!(writer.stream.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_parking_database_refuses_new_batches_with_no_journal_record() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let before = writer.stream.head().await.unwrap();
    writer.parking = true;
    assert_eq!(writer.transact(&put(1, 1, "late")).await.unwrap_err().code, "rtdb/parking");
    assert_eq!(writer.stream.head().await.unwrap(), before);
}

#[tokio::test]
async fn a_flush_cut_publishes_the_time_of_a_batch_without_rows() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let head = writer.head();
    let key = rtdb_types::TransactionKey {
        tx_id: rtdb_types::TxId(1),
        system_time: Timestamp(10),
    };
    let staged = rtdb_index::StagedWrite::new(key, head.live().latest_completed_tx(), Default::default())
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
        writer.sealing(),
        rtdb_types::MemoryBudget::new(1 << 20),
    );
    let uploaded = upload.upload().await.unwrap();
    let [Record::Publish(record)] = uploaded.publications.as_slice() else {
        panic!("expected one batch-time publication");
    };
    assert_eq!(head.with_staged_allocations().unwrap().published_table(record).unwrap(), &TableRef::new("rtdb", "batches"));
}

#[tokio::test]
async fn a_flush_cut_announces_the_live_rows_and_a_fresh_residence_opens_from_its_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "first")).await.unwrap();
    let last = writer.transact(&put(2, 2, "second")).await.unwrap();

    let announced = writer.flush().await.unwrap().expect("live rows are due");
    assert!(writer.head().live().last_writes().is_empty(), "read-back absorbed the flushed rows");
    assert_eq!(writer.flush().await.unwrap(), None, "nothing is left to cut");

    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut().basis, last.basis);
    assert!(reader.state().root.as_ref().is_some_and(|root| root.at == announced));
}

#[tokio::test]
async fn jobs_and_leases_name_the_newest_announced_root_not_the_one_the_residence_opened_from() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "first")).await.unwrap();
    let first = writer.flush().await.unwrap().expect("live rows are due");
    let job = writer.job_root().expect("a flushed holder plans jobs at its announced root");
    writer.transact(&put(2, 2, "second")).await.unwrap();
    let second = writer.flush().await.unwrap().expect("live rows are due");
    assert_ne!(first, second);
    let newest = writer.state().newest_root().cloned().unwrap();
    assert_eq!(newest.at, second);
    let later = writer.job_root().unwrap();
    assert_eq!((later.through, later.digest), (newest.announce.through.0, newest.announce.root));
    assert_ne!(later.digest, job.digest, "a later Announce advances the job root");
}

#[tokio::test]
async fn rows_after_the_root_replay_from_the_log_into_the_live_index() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let tail = writer.transact(&put(2, 2, "tail")).await.unwrap();

    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut().basis, tail.basis);
    assert_eq!(reader.head().live().last_writes().len(), 1, "only the tail batch is live");
}

#[tokio::test]
async fn successive_cuts_trim_the_journal_to_two_recovery_roots() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "a")).await.unwrap();
    let first = writer.flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(1)), "one root keeps the whole journal");
    writer.transact(&put(2, 2, "b")).await.unwrap();
    writer.flush().await.unwrap().unwrap();
    assert_eq!(writer.retained_floor(), Some(next(first).unwrap()));
}

#[tokio::test]
async fn a_held_position_stops_the_trim_at_the_hold() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.hold_journal([7; 16], Lsn(1), None).await.unwrap();
    for key in 1..=3 {
        writer.transact(&put(key, i64::from(key), "held")).await.unwrap();
        writer.flush().await.unwrap().unwrap();
    }
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
}

#[tokio::test]
async fn park_leaves_no_live_rows_and_a_successor_opens_from_the_parked_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let last = writer.transact(&put(1, 1, "parked")).await.unwrap();

    let parked = writer.park().await.unwrap();
    assert!(parked.through.0 > last.basis.position(), "the parked root covers the write and the publications after it");
    assert_eq!(parked.through.0 + 1, parked.announce_at.0);
    assert_eq!(writer.retained_floor(), Some(Lsn(parked.announce_at.0)));
    assert!(writer.head().live().last_writes().is_empty());
    assert!(!writer.parking, "admission reopens once parking returns");

    let mut woken = cell.writer(DATABASE, 2).await;
    assert!(woken.head().live().last_writes().is_empty());
    assert_eq!(woken.head().cut().basis, last.basis);
    woken.transact(&put(2, 2, "after wake")).await.unwrap();
    assert!(woken.flush().await.unwrap().is_some());
}

#[tokio::test]
async fn park_can_announce_an_empty_database() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let empty = writer.head().cut();

    let parked = writer.park().await.unwrap();
    assert_eq!(parked.through.0 + 1, parked.announce_at.0);

    let woken = cell.writer(DATABASE, 2).await;
    assert_eq!(woken.head().cut(), empty);
}

#[tokio::test]
async fn a_successor_fences_the_previous_writer_out_of_the_log() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    first.transact(&put(1, 1, "before")).await.unwrap();

    let mut second = cell.writer(DATABASE, 2).await;
    assert!(first.transact(&put(2, 2, "denied")).await.is_err(), "the fenced writer appends nothing");
    second.transact(&put(3, 3, "after")).await.unwrap();
}

#[tokio::test]
async fn store_read_turn_selects_exact_and_as_of_bases_at_the_bounded_head() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(&put(1, 1, "first")).await.unwrap();
    writer.hold_journal([11; 16], Lsn(1), None).await.unwrap();
    let control = Basis::new(first.basis.incarnation(), writer.state().head.0);
    let second = writer.transact(&put(2, 2, "second")).await.unwrap();

    assert_eq!(writer.enter_local_store_read(At::Exactly(first.basis)).await.unwrap().basis(), first.basis);
    assert_eq!(writer.enter_local_store_read(At::AsOf(first.system_time)).await.unwrap().basis(), first.basis);
    assert_eq!(writer.enter_local_store_read(At::AtLeast(first.basis)).await.unwrap().basis(), second.basis);
    assert!(writer.enter_local_store_read(At::Exactly(control)).await.is_err());
}

#[tokio::test]
async fn a_fork_child_writes_from_the_pinned_parent_root_and_the_parent_is_unaffected() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let forked = parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    assert!(at > forked.basis.position(), "the pinned root covers the write and the publications after it");
    assert_eq!(parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap(), (at, root));
    assert_eq!(parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap(), (at, root), "a repeat returns the first pin");
    parent.transact(&put(2, 2, "parent only")).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.at, pin.root)), Some((DATABASE, at, root)));
    assert_eq!(child.head().cut().basis.position(), at);
    child.transact(&put(3, 3, "child only")).await.unwrap();
    child.park().await.unwrap();

    let mut reopened = cell.writer(CHILD, 2).await;
    assert!(reopened.tx_status(&[1; 16]).await.is_ok(), "the inherited row survives the child's own cut");
    assert!(reopened.tx_status(&[3; 16]).await.is_ok(), "the child's row is in its own root");
    assert!(reopened.tx_status(&[2; 16]).await.is_err(), "the parent's later row is not the child's");
    assert!(parent.tx_status(&[3; 16]).await.is_err(), "the child's row is not the parent's");
    assert!(parent.tx_status(&[2; 16]).await.is_ok());

    // The parent goes, and only the child's registered roots name the inherited pages.
    cell.storage.dispose(DATABASE).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "collection kept the parent pages the child names");
}

#[tokio::test]
async fn a_fork_child_starts_from_the_parents_history_floor_at_the_pin() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let floor = parent.history_floor();
    assert!(floor > Timestamp::MIN, "the narrowed window put the parent's floor just below its root");
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    assert_eq!(cell.writer(CHILD, 1).await.history_floor(), floor);
    assert_eq!(cell.reader(CHILD).await.history_floor(), floor, "a follower of the child opens at the same floor");
}

#[tokio::test]
async fn a_fork_child_born_with_a_narrower_window_than_its_parents_announces_under_its_own() {
    let day = Duration::from_secs(86_400);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(crate::MAX_HISTORY_WINDOW).await.unwrap();
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    let floor = parent.history_floor();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();

    cell.logs.bear_fork(CHILD, DATABASE, at, root, ForkCut::Head, day).await.unwrap();
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.history_window(), day, "the fork root's window, not the parent's folded 35 days");
    assert_eq!(child.history_floor(), floor, "the child opens at the parent's floor at the pin");
    child.transact(&put(2, 2, "child only")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let through = child.state().announces.clone().unwrap().1.announce.t_through;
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
    writer.transact(&put(1, 1, "first")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let through = writer.state().announces.clone().unwrap().1.announce.t_through;
    assert_eq!(writer.history_floor(), Timestamp(through.0 - i64::try_from(day.as_micros()).unwrap()),
        "the first cut's floor trails by the birth window, not the 7-day default");
    assert_eq!(cell.reader(DATABASE).await.history_floor(), writer.history_floor(), "a follower folds the same birth window");
}

#[tokio::test]
async fn a_birth_window_out_of_bounds_is_refused_and_nothing_is_created() {
    let cell = Cell::new();
    for window in [Duration::ZERO, crate::MAX_HISTORY_WINDOW + Duration::from_micros(1)] {
        let refused = cell.logs.create_windowed(DATABASE, window).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.multi/history-window");
        assert!(cell.logs.head(DATABASE).await.is_err(), "no head was created");
        assert!(crate::multi::roots::newest_cold(cell.store.as_ref(), DATABASE).await.unwrap().is_none(), "no root object was written");
    }
}

#[tokio::test]
async fn a_fork_at_a_position_no_root_announces_refuses_as_basis_retired() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "a")).await.unwrap();
    let (old, _) = parent.retained_root(None).await.unwrap();
    assert_eq!(parent.fork(rtdb_lineage::Inc(CHILD), old + 1).await.unwrap_err().code, "rtdb/basis-retired");
}

#[tokio::test]
async fn a_grandchild_keeps_its_disposed_ancestors_unit_keys_while_its_root_reaches_their_files() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    let unit_keys = |cell: &Cell, inc: Uuid| {
        let (store, hex) = (cell.store.clone(), crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
        async move { store.list(Some(&rtdb_store::ObjectKey::new(format!("unit-keys/{hex}")).unwrap())).await.unwrap().len() }
    };
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited twice")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    let (child_at, child_root) = child.retained_root(None).await.unwrap();
    child.fork(rtdb_lineage::Inc(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    grandchild.transact(&put(3, 3, "grandchild")).await.unwrap();
    grandchild.retained_root(None).await.unwrap();
    assert!(grandchild.state().transactions.head().catalog.fold().sealed_keys()
        .any(|key| key.domain == crate::head::incarnation(DATABASE)), "the grandchild's summary names the parent's generation");

    cell.storage.dispose(DATABASE).await.unwrap();
    cell.storage.dispose(CHILD).await.unwrap();
    for step in 0..3 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(unit_keys(&cell, DATABASE).await > 0, "the grandchild's root keeps the parent's unit key");
    let mut reader = cell.reader(GRANDCHILD).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "the grandchild still reads the files sealed under its ancestor");

    cell.storage.dispose(GRANDCHILD).await.unwrap();
    for step in 3..6 {
        cell.at(10 + step * 60_000_005);
        collect_all(&cell).await;
    }
    assert!(unit_keys(&cell, DATABASE).await > 0, "a generation not yet destroyed keeps its unit key for the keyring step");
}

#[tokio::test]
async fn a_disposed_parent_keeps_what_a_live_child_pins_until_the_child_goes_and_collection_runs() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    let pages = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_store::ObjectKey::new("catalog").unwrap())).await.unwrap().len() }
    };
    let before = pages(&cell).await;
    assert!(before > 0);

    cell.storage.dispose(DATABASE).await.unwrap();
    cell.storage.dispose(DATABASE).await.unwrap();
    assert_eq!(pages(&cell).await, before, "the child's pinned root keeps the parent's pages");

    cell.storage.dispose(CHILD).await.unwrap();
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
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.retained_root(None).await.unwrap();
    cell.storage.dispose(CHILD).await.unwrap();
    assert_eq!(parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap_err().code, "rtdb/fork-child-disposed");
}

#[tokio::test]
async fn a_fork_child_opens_from_its_birth_root_alone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    assert!(cell.store.list(Some(&rtdb_store::ObjectKey::new("forks").unwrap())).await.unwrap().is_empty(), "no fork marker is written");

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(child.state().forked.map(|(parent, pin)| (parent, pin.at, pin.root)), Some((DATABASE, at, root)));
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the child reads the parent's row through the basis its birth root names");
    cell.create(Uuid::from_u128(9)).await;
    assert!(cell.writer(Uuid::from_u128(9), 1).await.state().forked.is_none(), "a database born empty is no fork child");
}

#[tokio::test]
async fn a_fork_keeps_its_position_offset_after_reopening_past_its_first_record() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "parent")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    child.park().await.unwrap();
    assert!(child.retained_floor().unwrap() > Lsn(1));

    let mut reopened = cell.writer(CHILD, 2).await;
    let receipt = reopened.transact(&put(3, 3, "after reopen")).await.unwrap();
    let head = cell.committed(CHILD).await;
    assert_eq!(receipt.basis.position(), at + head.0);
}

#[tokio::test]
async fn a_fork_pin_is_registered_and_keeps_the_parent_root_before_the_child_announces() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    let pin = parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes());
    assert_eq!(pin.map(|pin| (pin.at, pin.root)), Some((at, root)));
    assert!(cell.storage.root_registered(DATABASE, at, root).await.unwrap());

    parent.reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_some(), "a child with no root of its own keeps its pin");
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "collection kept the pinned parent root");
}

#[tokio::test]
async fn a_released_pin_lets_the_parent_files_go_once_the_child_has_announced() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(3, 3, "child only")).await.unwrap();
    child.park().await.unwrap();

    parent.reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none(), "the child's own root releases the pin");
    let incarnation: String = crate::head::incarnation(DATABASE).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let pages = |cell: &Cell| {
        let (store, prefix) = (cell.store.clone(), format!("catalog/{incarnation}"));
        async move { store.list(Some(&rtdb_store::ObjectKey::new(prefix).unwrap())).await.unwrap().len() }
    };
    let before = pages(&cell).await;
    cell.storage.dispose(DATABASE).await.unwrap();
    assert!(!cell.storage.root_registered(DATABASE, at, root).await.unwrap(), "no needed pin keeps the parent's roots registered");
    collect_all(&cell).await;
    assert!(pages(&cell).await < before, "the parent's own pages go in the next pass");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "the pages the child's root reaches stay");
}

#[tokio::test]
async fn a_disposed_childs_pin_is_released() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, _) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.storage.dispose(CHILD).await.unwrap();
    parent.reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none());
}

#[tokio::test]
async fn a_parent_disposed_right_after_a_fork_keeps_the_childs_basis_until_the_child_announces() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.storage.dispose(DATABASE).await.unwrap();

    let pages = |cell: &Cell| {
        let store = cell.store.clone();
        async move { store.list(Some(&rtdb_store::ObjectKey::new("catalog").unwrap())).await.unwrap().len() }
    };
    for at_micros in [10, 10 + 60_000_005, 10 + 120_000_010] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the registered pin keeps the basis though the parent never announced it");
    child.transact(&put(3, 3, "child only")).await.unwrap();
    child.park().await.unwrap();

    let before = pages(&cell).await;
    for at_micros in [10 + 120_000_011, 10 + 180_000_016, 10 + 240_000_021] {
        cell.at(at_micros);
        collect_all(&cell).await;
    }
    assert!(pages(&cell).await < before, "once the child announces, the pin goes and the parent's own pages follow");
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "the child's own root keeps what it inherited");
}

#[tokio::test]
async fn collection_leaves_an_object_no_record_retires_and_no_tenure_tagged() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let stray = rtdb_store::ObjectKey::new(format!("~objects/{}/0000", Uuid::new_v4().simple())).unwrap();
    cell.store.put(&stray, bytes::Bytes::from_static(b"stray")).await.unwrap();

    assert_eq!(collect_all(&cell).await.deleted, 0, "no pass lists the domain for candidates");
    assert!(cell.store.get(&stray).await.is_ok());
}

#[tokio::test]
async fn an_unrooted_upload_survives_collection_until_its_tenure_is_fenced() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "rooted")).await.unwrap();
    writer.flush().await.unwrap();
    let upload = rtdb_store::ObjectKey::new(format!("~objects/{}/0000", Uuid::from_u128(9).simple())).unwrap();
    writer.sealing().put(&upload, bytes::Bytes::from_static(b"a worker's output, not yet published")).await.unwrap();
    assert_eq!(crate::domain::tags::of(cell.store.as_ref(), DATABASE).await.unwrap()[&upload][0].epoch, writer.authority().unwrap().epoch.0,
        "tagged before it was uploaded");

    collect_all(&cell).await;
    assert!(cell.store.get_fresh(&upload).await.is_ok(), "its tenure may still publish it");

    writer.park().await.unwrap();
    let _successor = cell.writer(DATABASE, 2).await;
    assert!(cell.store.get_fresh(&upload).await.is_err(),
        "the successor's registration ends the tenure, and that event collects what nothing names");
    assert!(!crate::domain::tags::of(cell.store.as_ref(), DATABASE).await.unwrap().contains_key(&upload), "its tag went with it");
}

#[tokio::test]
async fn a_tag_goes_once_a_root_reaches_its_object() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap();
    let tagged_pages = crate::domain::tags::of(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(tagged_pages.keys().any(|key| key.as_str().starts_with("catalog/")), "the flush tagged its pages");

    collect_all(&cell).await;
    let after = crate::domain::tags::of(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(tagged_pages.keys().all(|key| !after.contains_key(key)), "the announced root's record adds them, so reachability governs them");
}

#[tokio::test]
async fn after_rotation_flushes_and_compactions_seal_under_the_new_generation() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    let sealed = |writer: &MultiDatabase| writer.state().transactions.head().catalog.fold().sealed_keys()
        .collect::<std::collections::BTreeSet<_>>();
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    assert_eq!(sealed(&writer), [keys.name(1)].into());

    writer.rotate_keys().await.unwrap();
    writer.transact(&put(2, 2, "after")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    assert_eq!(sealed(&writer), [keys.name(1), keys.name(2)].into(), "the new flush is sealed under the new generation");
    assert_eq!(writer.state().transactions.head().catalog.fold().page_keys().collect::<Vec<_>>(), [keys.name(2)],
        "a catalog within one root's re-sealing budget moves whole at the first root after the rotation");
    let (_, newest) = writer.state().announces.clone().unwrap();
    assert_eq!(newest.announce.keys, [keys.name(1), keys.name(2)], "the root names the old generation for its files alone");

    let root = writer.job_root().expect("an announced root");
    assert_eq!(root.generation, 2, "a job seals under the holder's current generation");
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 files are offered for compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");
    let generations = built.wire().outputs.iter().flat_map(rtdb_index::catalog::publish::sealed_under)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(generations, [(keys.name(2).domain.0, 2)].into(), "the compaction output is sealed under the new generation");
}

#[tokio::test]
async fn an_erase_taints_the_files_before_it_and_their_compaction_clears_the_taint_under_the_new_generation() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    writer.transact(&put(2, 2, "kept")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let rollup = cell.storage.compaction_requests(DATABASE, writer.job_root().unwrap()).await.unwrap().remove(0);
    let built = worker.build(&rollup, &cancellation).await.unwrap().expect("the L0 roll-up is offered");
    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));

    let erased = writer.transact(&request(3, Op::Erase { table: table(), ids: vec![EntityId::Integer(1)], permit_digest: None })).await.unwrap().basis.position();
    writer.transact(&put(4, 4, "after")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let tainted = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move { catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count() }
    };
    assert_eq!(tainted(&writer).await, 1, "the level-1 file admitted before the erase may hold its rows");
    let root = writer.job_root().unwrap();
    // The new L0 file rolls up with the tainted level-1 file, so the roll-up is its rewrite; alone, it would be
    // rewritten at its own level (`table_jobs`).
    let rewrite = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { .. }))
        .expect("the tainted file is offered for compaction");
    assert!(cell.storage.rewrite_requests(DATABASE, root).await.unwrap().is_empty(),
        "a tainted file is never byte-copied under the new generation");
    let built = worker.build(&rewrite, &cancellation).await.unwrap().expect("offered");
    assert_eq!(built.publication().absorbs_erase, Some(rtdb_types::kernel::Pos(erased)),
        "the rewrite applies the erase's mask and witnesses it");
    let generations = built.wire().outputs.iter().flat_map(rtdb_index::catalog::publish::sealed_under)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(generations, [(keys.name(2).domain.0, 2)].into(), "the erase rotated the generation the rewrite seals under");
    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    assert_eq!(tainted(&writer).await, 0);
    assert!(writer.tx_status(&[2; 16]).await.is_ok(), "the rows the erase spared still read");
}

fn erase(key: u8, id: i64) -> Transact {
    request(key, Op::Erase { table: table(), ids: vec![EntityId::Integer(id)], permit_digest: None })
}

fn applied(writer: &MultiDatabase, ancestor: Uuid) -> u64 {
    writer.state().transactions.head().meta.ancestors().iter()
        .find(|entry| entry.incarnation == *ancestor.as_bytes()).expect("an ancestor").applied
}

#[tokio::test]
async fn a_parents_erase_after_a_fork_reaches_the_childs_copies_through_its_notice() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "erased everywhere")).await.unwrap();
    parent.transact(&put(2, 2, "kept")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(applied(&child, DATABASE), at, "the child starts its parent's cursor at the fork");

    let erased = parent.transact(&erase(3, 1)).await.unwrap().basis.position();
    child.reclaim_keys().await.unwrap();
    assert_eq!(applied(&child, DATABASE), erased, "the child applied the parent's notice");
    child.reclaim_keys().await.unwrap();
    assert_eq!(applied(&child, DATABASE), erased, "a notice is applied once");

    child.transact(&put(4, 4, "child")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let tainted = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move { catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count() }
    };
    assert!(tainted(&child).await > 0, "the child's own erase taints the inherited copies");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(CHILD, child.job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            child.accept_job(JobReply::Built(built)).await.unwrap();
        }
    }
    assert_eq!(tainted(&child).await, 0, "the merge dropped the erased rows from the child's copies");
    assert!(child.tx_status(&[2; 16]).await.is_ok());
}

#[tokio::test]
async fn a_notice_names_its_rows_by_oid_and_keyed_iid_and_the_child_erases_the_entity_it_inherited() {
    use rtdb_maintenance::ErasedSource;
    use rtdb_types::kernel::Pos;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put_subject(1, 0)).await.unwrap();
    parent.flush().await.unwrap().expect("live rows are due");
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let subject = EntityId::String(SUBJECT.into());

    let erased = parent.transact(&request(3, Op::Erase { table: table(), ids: vec![subject.clone()], permit_digest: None })).await.unwrap().basis.position();
    let directory = rtdb_store::ObjectKey::new(format!("data/{}/erasures", parent.options.domain)).unwrap();
    let written = parent.store.list(Some(&directory)).await.unwrap();
    assert!(written.len() >= 2, "the erase wrote its notice and a page");
    for object in written {
        let bytes = parent.store.get(&object.key).await.unwrap();
        assert!(!holds_subject(&bytes), "{} names the erased subject", object.key);
        assert!(!bytes.windows(4).any(|window| window == b"docs"), "{} names the erased table", object.key);
    }

    let source = cell.storage.erasures(DATABASE, &parent.state().transactions.head().catalog).unwrap();
    let erases = source.erases(&table(), Pos(0), Pos(erased)).await.unwrap().expect("the notice is readable");
    assert_eq!(erases.iter().map(|erase| erase.at).collect::<Vec<_>>(), [Pos(erased)]);
    let inherited = child.head().snapshot.iids(&table()).of(&subject);
    assert_eq!(source.subjects(&table(), Pos(erased), 0).await.unwrap(), [inherited],
        "the parent's notice names the entity the child inherited by the iid the child keys it under");

    child.reclaim_keys().await.unwrap();
    assert_eq!(applied(&child, DATABASE), erased, "the child applied the parent's notice");
    let owed = child.state().transactions.owed_notice().expect("the child's erase owes its own notice").clone();
    assert_eq!(owed.erased(), [(table(), inherited)], "the child erased the inherited entity by its iid");
}

#[tokio::test]
async fn a_flush_writes_its_rows_statistics_to_the_stats_page_and_a_follower_folds_the_same() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3u8 {
        writer.transact(&put(key, i64::from(key), "counted")).await.unwrap();
    }
    writer.flush().await.unwrap().expect("live rows are due");
    let head = writer.head();
    let stats = head.catalog.table_catalog().metadata(&table()).expect("the flush counted the table").clone();
    assert_eq!(stats.row_count, 3);
    assert!(!stats.hlls.is_empty(), "the flush sketched the table's columns");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog.table_catalog().metadata(&table()), Some(&stats));
    assert_eq!(follower.head().image().unwrap().top_digest(), head.image().unwrap().top_digest());
}

#[tokio::test]
async fn an_erase_leaves_no_sketch_of_the_erased_table_holding_its_values() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put_subject(1, 0)).await.unwrap();
    writer.transact(&put(2, 2, "kept")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let sketches = |writer: &MultiDatabase| writer.head().catalog.table_catalog().metadata(&table()).map(|meta| meta.hlls.clone());
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "the flush sketched the subject's values");

    writer.transact(&put(3, 3, "before the erase")).await.unwrap();
    writer.transact(&request(4, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "the erase dropped every sketch of its table");
    writer.flush().await.unwrap().expect("live rows are due");
    assert_eq!(sketches(&writer).map(|hlls| hlls.len()), Some(0), "a tail from before the erase adds no sketch");
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().catalog.table_catalog().metadata(&table()).map(|meta| meta.hlls.len()), Some(0));

    writer.transact(&put(5, 5, "after the erase")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    assert!(sketches(&writer).is_some_and(|hlls| !hlls.is_empty()), "rows written after the erase are sketched again");
}

#[tokio::test]
async fn a_fork_child_derives_the_same_iids_as_its_parent() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put_subject(1, 0)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    let subject = EntityId::String(SUBJECT.into());
    for table in [table(), TableRef::new("public", "registered_after_the_fork")] {
        assert_eq!(child.head().snapshot.iids(&table).of(&subject), parent.head().snapshot.iids(&table).of(&subject), "{table}");
    }
}

#[tokio::test]
async fn a_child_that_dropped_the_table_applies_its_parents_notice_and_skips_the_table() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put_subject(1, 0)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let dropped = child.transact(&request(2, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Drop })).await.unwrap();
    assert!(matches!(dropped.outcome, rtdb_tx::transact::Outcome::Then), "{dropped:?}");

    let subject = EntityId::String(SUBJECT.into());
    let erased = parent.transact(&request(3, Op::Erase { table: table(), ids: vec![subject], permit_digest: None })).await.unwrap().basis.position();
    child.reclaim_keys().await.unwrap();
    assert_eq!(applied(&child, DATABASE), erased, "the notice is applied, its dropped table skipped rather than refused");
}

#[tokio::test]
async fn a_child_forked_between_its_parents_erase_and_rewrite_drops_the_erased_rows_from_its_copies() {
    use rtdb_storage::sealing::{unit::UnitHeader, unit_keys::UnitKeys, unit_store::{UnitStore, is_unit}};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    write_subject(&mut parent, 1).await;
    parent.transact(&request(4, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let tainted = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move { catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count() }
    };
    assert!(tainted(&child).await > 0, "the child's copies were admitted before the parent's erase");

    drain(&cell, CHILD, &mut child, 10).await;
    assert_eq!(tainted(&child).await, 0, "the child's rewrite masked its copies with the parent's pre-fork notice");
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let unit_keys = UnitKeys::new(Arc::clone(&raw), Arc::clone(child.stream.keys.service()), rtdb_types::MemoryBudget::new(1 << 20));
    let units = UnitStore::new(Arc::clone(&raw), Arc::new(unit_keys));
    let mut opened = 0;
    for object in raw.list(None).await.unwrap() {
        if !is_unit(&object.key) { continue; }
        let sealed = raw.get(&object.key).await.unwrap();
        if UnitHeader::parse(&object.key, &sealed).unwrap().key.domain != crate::head::incarnation(CHILD) { continue; }
        assert!(!holds_subject(&units.get(&object.key).await.unwrap()), "{} copies the erased subject under the child's key", object.key);
        opened += 1;
    }
    assert!(opened > 0, "the child sealed its rewrite under its own key");
}

/// Runs every compaction `writer`'s root offers until no file its fork caps name remains, flushing a write first.
async fn materialize(cell: &Cell, inc: Uuid, writer: &mut MultiDatabase, key: u8) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.transact(&put(key, i64::from(key), "materialize")).await.unwrap();
    writer.flush().await.unwrap();
    for _ in 0..16 {
        if !writer.settle_fork_caps().await.unwrap() { return; }
        for request in cell.storage.compaction_requests(inc, writer.job_root().unwrap()).await.unwrap() {
            if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                writer.accept_job(JobReply::Built(built)).await.unwrap();
            }
        }
        writer.flush().await.unwrap();
    }
    panic!("the fork's capped files were not all rewritten");
}

/// How many `docs` rows `writer`'s head reads, resolved through the same reads a transaction makes.
async fn visible_docs(writer: &MultiDatabase) -> u64 {
    visible_docs_at(writer, writer.head().cut()).await
}

/// How many `docs` rows `writer`'s head reads as of `cut`.
async fn visible_docs_at(writer: &MultiDatabase, cut: rtdb_index::head::Cut) -> u64 {
    use rtdb_index::catalog::{Limits, UnannouncedBudget};
    use rtdb_query::{CountRange, ReadKey};
    let head = writer.head();
    let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec!["text".into()], valid_at: None } };
    let mut admission = UnannouncedBudget::new(Limits { unannounced_bytes: 1 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    let reads = rtdb_query::prefetch(&head, &writer.options.buffers, &std::collections::BTreeSet::from([key.clone()]), cut, &mut admission)
        .await.unwrap();
    reads.count(&key).expect("the count was prefetched")
}

/// A database with one flushed row at `c`, the time this returns, and a second row after it.
/// It also returns the undone write's cut.
async fn written_past(cell: &Cell) -> (MultiDatabase, Timestamp, rtdb_index::head::Cut) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "before the restore point")).await.unwrap();
    writer.flush().await.unwrap();
    let c = writer.head().cut().system_time;
    let undone = writer.transact(&put(2, 2, "undone")).await.unwrap();
    (writer, c, rtdb_index::head::Cut { basis: undone.basis, system_time: undone.system_time })
}

#[tokio::test]
async fn a_restore_hides_the_writes_after_its_time_at_once_and_later_writes_read() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, undone) = written_past(&cell).await;
    let restored = writer.restore_to(c, None).await.unwrap();
    assert_eq!((restored.cap, restored.kept.clone()), (c, None));
    assert_eq!(writer.last_restored(), Some(restored.clone()), "the fold keeps the restore, so a repeat at the same time is done");
    assert_eq!(visible_docs(&writer).await, 1, "the write after the restore's time reads as never written");
    assert!(writer.tx_status(&[2; 16]).await.is_err());
    assert_eq!(visible_docs_at(&writer, undone).await, 1, "an as-of read between the restore's time and the restore reads the state then");
    writer.transact(&put(3, 3, "after the restore")).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 2, "writes go on above the restore");
    assert_eq!(visible_docs(&cell.reader(DATABASE).await).await, 2, "a follower folds the restore alike");
}

#[tokio::test]
async fn an_erase_between_the_restore_time_and_the_restore_stays_applied() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.transact(&erase(4, 1)).await.unwrap();
    writer.restore_to(c, None).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 0, "the erase is never undone, and the row after the restore's time is hidden");
}

#[tokio::test]
async fn an_erase_after_a_restore_reaches_the_files_from_before_it_and_the_forks_taken_before_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    let (at, root) = writer.retained_root(None).await.unwrap();
    writer.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    writer.restore_to(c, None).await.unwrap();

    let erased = writer.transact(&erase(5, 1)).await.unwrap().basis.position();
    drain(&cell, DATABASE, &mut writer, 10).await;
    let catalog = Arc::clone(&writer.state().transactions.head().catalog);
    assert_eq!(catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count(), 0,
        "the masked rewrite reached the files admitted before the restore");
    child.reclaim_keys().await.unwrap();
    assert_eq!(applied(&child, DATABASE), erased, "a fork taken before the restore receives the erase's notice");
}

#[tokio::test]
async fn a_compaction_planned_right_after_a_restore_publishes() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.restore_to(c, None).await.unwrap();
    let root = writer.job_root().unwrap();
    let record = writer.head().meta.restores().last().unwrap().at;
    assert_eq!(root.through, record, "the root announced after the restore runs through its record");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let requests = cell.storage.compaction_requests(DATABASE, root).await.unwrap();
    assert!(!requests.is_empty(), "the files the restore caps are offered for rewrite");
    for request in requests {
        let built = worker.build(&request, &cancellation).await.unwrap().expect("a job planned on the new root builds");
        assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied),
            "a job planned at the restore's record read the files under its cap");
    }
}

#[tokio::test]
async fn a_fork_of_the_root_a_restore_announces_opens_at_the_restored_state() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    writer.restore_to(c, None).await.unwrap();
    let (at, root) = writer.retained_root(None).await.unwrap();
    assert!(at > writer.head().cut().basis.position(), "the root runs through the restore record, above the last batch");
    writer.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await;
    assert_eq!(visible_docs(&child).await, 1, "the child reads the restored state, the undone write hidden");
}

#[tokio::test]
async fn keep_undone_forks_the_head_before_the_restore() {#[tokio::test]
async fn keep_undone_forks_the_head_before_the_restore() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (mut writer, c, _) = written_past(&cell).await;
    let restored = writer.restore_to(c, Some("before-restore".into())).await.unwrap();
    let kept = restored.kept.clone().expect("keep_undone names the fork that keeps the undone head");
    assert_eq!(kept.name, "before-restore", "the kept fork comes with the name it is bound to");
    assert_eq!(writer.last_restored(), Some(restored.clone()), "the record carries the kept fork and its name");
    let kept = kept.child;
    let pin = writer.head().meta.fork_pin(kept.as_bytes()).expect("the restore record pins the undone head for the kept fork");
    assert_eq!((pin.at, pin.root), (restored.at, restored.root));
    cell.child_for(kept, DATABASE, pin.at, pin.root).await;
    let child = cell.writer(kept, 1).await;
    assert_eq!(visible_docs(&child).await, 2, "the kept fork reads the head the restore undid");
    assert_eq!(visible_docs(&writer).await, 1);
}


/// A fork of `parent` at system time `time`, pinned and opened as `CHILD`'s writer.
async fn capped_fork(cell: &Cell, parent: &mut MultiDatabase, time: Timestamp) -> MultiDatabase {
    capped_fork_as(cell, parent, time, CHILD).await
}

async fn capped_fork_as(cell: &Cell, parent: &mut MultiDatabase, time: Timestamp, child: Uuid) -> MultiDatabase {
    let point = parent.fork_point(time).await.unwrap();
    assert_eq!(point.cap, Some(time), "a time below the head caps the fork");
    assert_eq!(parent.fork(rtdb_lineage::Inc(child), point.at).await.unwrap(), (point.at, point.root));
    cell.capped_child(child, DATABASE, point.at, point.root, time).await;
    cell.writer(child, 1).await
}

#[tokio::test]
async fn a_fork_at_a_cut_between_two_writes_has_the_first_and_not_the_second_and_keeps_its_own_after_compaction() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    parent.transact(&put(2, 2, "after the cut")).await.unwrap();
    let range = parent.restorable_range().await.unwrap();
    assert!(range.from <= cut && cut < range.through, "the cut is inside the window");

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    assert_eq!(child.head().meta.fork_caps().len(), 1, "the child reads its inherited files under the cap until it rewrites them");
    assert_eq!(visible_docs(&child).await, 1, "before any compaction the child reads the row written before the cut, and not the one after");
    assert!(child.tx_status(&[1; 16]).await.is_ok() && child.tx_status(&[2; 16]).await.is_err());
    child.transact(&put(3, 3, "the child's own")).await.unwrap();
    assert_eq!(visible_docs(&child).await, 2, "the child writes at once");
    materialize(&cell, CHILD, &mut child, 10).await;

    assert!(child.head().meta.fork_caps().is_empty(), "the cap is gone once every inherited file is rewritten");
    assert_eq!(visible_docs(&child).await, 3, "the same rows after compaction, with the one it wrote while materializing");
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the write before the cut is the child's");
    assert!(child.tx_status(&[2; 16]).await.is_err(), "the write after the cut is not");
    assert!(child.tx_status(&[3; 16]).await.is_ok(), "the child's own write survives its compaction");
    assert!(child.tx_status(&[10; 16]).await.is_ok(), "and so does the one after its fork");
    assert!(parent.tx_status(&[2; 16]).await.is_ok(), "the parent keeps its own");
}

/// Runs once every compaction `writer`'s root offers.
async fn compact_all(cell: &Cell, inc: Uuid, writer: &mut MultiDatabase) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(inc, writer.job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            writer.accept_job(JobReply::Built(built)).await.unwrap();
        }
    }
}

/// The latest expiry a pin at `time` may take.
fn longest(time: Timestamp) -> Timestamp {
    Timestamp(time.0 + i64::try_from(rtdb_index::fold_meta::MAX_HISTORY_WINDOW.as_micros()).unwrap())
}

/// A database whose one-microsecond window has passed the first of three flushed writes, a second apart, with a pin
/// at the first's time taken before the window passed it.
async fn pinned_past_the_window(cell: &Cell) -> (MultiDatabase, Timestamp) {
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(1_000_000);
    let first = writer.transact(&put(1, 1, "pinned")).await.unwrap();
    writer.flush().await.unwrap();
    writer.pin_time("nightly", first.system_time, longest(first.system_time)).await.unwrap();
    for key in 2..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.transact(&put(key, i64::from(key), "after the pin")).await.unwrap();
        writer.flush().await.unwrap();
    }
    (writer, first.system_time)
}

#[tokio::test]
async fn a_pin_holds_the_floor_and_the_horizon_and_its_release_lets_them_rise() {
    let cell = Cell::new();
    let (mut writer, time) = pinned_past_the_window(&cell).await;
    assert!(writer.history_floor() <= time, "the pin holds the floor at its time");
    assert!(writer.state().compaction_horizon() <= time, "and the horizon");
    assert_eq!(writer.head().meta.pin("nightly").map(|pin| pin.time), Some(time));
    assert_eq!(writer.pin_time("nightly", Timestamp(time.0 + 1), longest(Timestamp(time.0 + 1))).await.unwrap_err().code, "rtdb/pin-conflict");

    writer.release_pin("nightly").await.unwrap();
    writer.release_pin("nightly").await.unwrap();
    cell.at(4_000_000);
    writer.transact(&put(4, 4, "after the release")).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.history_floor() > time, "released, the floor rises with the window");
    assert!(writer.state().compaction_horizon() > time, "and so does the horizon");
    assert_eq!(writer.pin_time("late", time, longest(time)).await.unwrap_err().code, "rtdb/basis-retired", "a pin below the floor is refused");
}

#[tokio::test]
async fn a_pin_beyond_the_maximum_window_is_refused_and_one_within_it_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(&put(1, 1, "pinned")).await.unwrap();
    let beyond = writer.pin_time("nightly", first.system_time, Timestamp(longest(first.system_time).0 + 1)).await.unwrap_err();
    assert_eq!(beyond.code, rtdb_types::PIN_OUT_OF_WINDOW, "a pin is not taken past the maximum window");
    assert!(writer.head().meta.pin("nightly").is_none());
    let held = writer.pin_time("nightly", first.system_time, longest(first.system_time)).await.unwrap();
    assert_eq!(held.expires, longest(first.system_time));
    assert_eq!(cell.reader(DATABASE).await.head().meta.oldest_pin(), Some(first.system_time), "a follower folds it alike");
}

#[tokio::test]
async fn a_fork_at_a_pins_time_works_after_the_window_has_passed_it() {
    let cell = Cell::new();
    let (mut writer, time) = pinned_past_the_window(&cell).await;
    assert!(writer.restorable_range().await.unwrap().from <= time);
    let child = capped_fork(&cell, &mut writer, time).await;
    assert_eq!(visible_docs(&child).await, 1, "the fork reads the state at the pin's time");
}

#[tokio::test]
async fn an_erase_after_a_pin_is_absent_at_the_pins_time_before_and_after_its_masked_rewrite() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    writer.transact(&put(2, 2, "kept")).await.unwrap();
    writer.flush().await.unwrap();
    let time = writer.head().cut().system_time;
    writer.pin_time("nightly", time, longest(time)).await.unwrap();
    writer.transact(&erase(3, 1)).await.unwrap();
    writer.flush().await.unwrap();
    let child = capped_fork(&cell, &mut writer, time).await;
    assert_eq!(visible_docs(&child).await, 1, "before the rewrite, the erase is absent at the pin's time");
    drain(&cell, DATABASE, &mut writer, 10).await;
    let later = capped_fork_as(&cell, &mut writer, time, Uuid::from_u128(0xc2)).await;
    assert_eq!(visible_docs(&later).await, 1, "after the rewrite too");
    let manifest = writer.export_pin("nightly").await.unwrap();
    assert!(manifest.erased_through.is_some(), "the export records the erase position it was taken at");
    let catalog = Arc::clone(&writer.state().transactions.head().catalog);
    assert_eq!(catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count(), 0,
        "after the rewrite, no file the pin keeps holds the erased rows");
}

#[tokio::test]
async fn an_export_names_the_files_at_the_pin_and_refuses_as_superseded_after_a_rewrite() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(&put(1, 1, "before the pin")).await.unwrap();
    writer.flush().await.unwrap();
    writer.transact(&put(2, 2, "after the pin")).await.unwrap();
    writer.flush().await.unwrap();
    assert_eq!(writer.basis_time(first.basis).await.unwrap(), first.system_time, "an export at a basis pins its batch's time");
    writer.pin_time("nightly", first.system_time, longest(first.system_time)).await.unwrap();

    let manifest = writer.export_pin("nightly").await.unwrap();
    assert_eq!(manifest.cap, Some(first.system_time), "the export reads as of the pin's time");
    assert!(manifest.definitions.iter().all(|(name, _)| *name == table()));
    assert!(!manifest.files.is_empty() && !manifest.keys.is_empty(), "it names the current files and their keys");
    let ticket = manifest.ticket().unwrap();
    assert_eq!(writer.open_export(&ticket).await.unwrap(), manifest);
    assert_eq!(writer.export_pin("other").await.unwrap_err().code, "rtdb/pin-unknown");

    compact_all(&cell, DATABASE, &mut writer).await;
    let error = writer.open_export(&ticket).await.unwrap_err();
    assert_eq!((error.code.as_str(), error.category), ("rtdb/export-superseded", AnomalyCategory::Unavailable));
    let again = writer.export_pin("nightly").await.unwrap().ticket().unwrap();
    assert!(writer.open_export(&again).await.is_ok(), "the control plane exports again");
    writer.release_pin("nightly").await.unwrap();
    assert_eq!(writer.open_export(&again).await.unwrap_err().code, "rtdb/pin-unknown");
}

#[tokio::test]
async fn a_fork_at_the_earliest_restorable_time_serves_store_reads_there() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let first = parent.transact(&put(1, 1, "first")).await.unwrap();
    parent.flush().await.unwrap();
    parent.transact(&put(2, 2, "second")).await.unwrap();
    let range = parent.restorable_range().await.unwrap();
    let floor = parent.state().store_purge_floor.max(parent.head().meta.store_history_floor());
    assert!(floor == 0 || range.from > Timestamp::MIN, "a store floor bounds the range from below");
    let cut = range.from.max(first.system_time);
    assert!(parent.fork_point(Timestamp(range.from.0.saturating_sub(1))).await.is_err() || range.from == Timestamp::MIN,
        "a time below the range is refused");

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    assert!(child.enter_local_store_read(At::AsOf(cut)).await.is_ok(), "the child serves store reads at its restore point");
    assert_eq!(visible_docs(&child).await, 1);
}

#[tokio::test]
async fn a_grandchild_of_a_capped_child_keeps_both_caps_until_it_has_rewritten_what_it_inherits() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    parent.transact(&put(2, 2, "after the cut")).await.unwrap();
    let mut child = capped_fork(&cell, &mut parent, cut).await;
    child.transact(&put(3, 3, "the child's own")).await.unwrap();
    child.flush().await.unwrap();
    let child_cut = child.head().cut().system_time;
    child.transact(&put(4, 4, "after the child's cut")).await.unwrap();

    let point = child.fork_point(child_cut).await.unwrap();
    child.fork(rtdb_lineage::Inc(GRANDCHILD), point.at).await.unwrap();
    cell.capped_child(GRANDCHILD, CHILD, point.at, point.root, child_cut).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(grandchild.head().meta.fork_caps().len(), 2);
    materialize(&cell, GRANDCHILD, &mut grandchild, 20).await;
    for (key, kept) in [(1, true), (2, false), (3, true), (4, false)] {
        assert_eq!(grandchild.tx_status(&[key; 16]).await.is_ok(), kept, "write {key}");
    }
}

#[tokio::test]
async fn an_erase_between_the_cut_and_the_fork_moment_never_reaches_the_child_as_rows() {
    use rtdb_storage::sealing::{unit::UnitHeader, unit_keys::UnitKeys, unit_store::{UnitStore, is_unit}};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let written = write_subject(&mut parent, 1).await;
    let cut = parent.head().cut().system_time;
    parent.transact(&put(5, 5, "after the cut")).await.unwrap();
    parent.flush().await.unwrap();
    let erased = parent.transact(&request(6, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await
        .unwrap().basis.position();
    assert!(erased > *written.last().unwrap());

    let mut child = capped_fork(&cell, &mut parent, cut).await;
    assert!(applied(&child, DATABASE) < erased, "the child's cursor starts at the cut, below the erase inside its root");
    assert!(!child.head().meta.fork_caps().is_empty(), "before its compaction the child reads its inherited files under the cap");
    child.reclaim_keys().await.unwrap();
    assert!(applied(&child, DATABASE) >= erased, "the child applied the notice its cap would hide");
    materialize(&cell, CHILD, &mut child, 10).await;

    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let unit_keys = UnitKeys::new(Arc::clone(&raw), Arc::clone(child.stream.keys.service()), rtdb_types::MemoryBudget::new(1 << 20));
    let units = UnitStore::new(Arc::clone(&raw), Arc::new(unit_keys));
    let mut opened = 0;
    for object in raw.list(None).await.unwrap() {
        if !is_unit(&object.key) { continue; }
        let sealed = raw.get(&object.key).await.unwrap();
        if UnitHeader::parse(&object.key, &sealed).unwrap().key.domain != crate::head::incarnation(CHILD) { continue; }
        assert!(!holds_subject(&units.get(&object.key).await.unwrap()), "{} holds the erased subject under the child's key", object.key);
        opened += 1;
    }
    assert!(opened > 0, "the child sealed its rewrite under its own key");
}

#[tokio::test]
async fn an_erase_after_the_root_is_pinned_and_before_the_child_is_born_reaches_the_child_alike() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    write_subject(&mut parent, 1).await;
    let cut = parent.head().cut().system_time;
    parent.transact(&put(5, 5, "after the cut")).await.unwrap();
    let point = parent.fork_point(cut).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), point.at).await.unwrap();
    let erased = parent.transact(&request(6, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await
        .unwrap().basis.position();
    cell.capped_child(CHILD, DATABASE, point.at, point.root, cut).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.reclaim_keys().await.unwrap();
    assert!(applied(&child, DATABASE) >= erased, "the notice after the root reaches the child as any later one does");
    materialize(&cell, CHILD, &mut child, 10).await;
    assert!(child.tx_status(&[5; 16]).await.is_err(), "the parent's write after the cut is not the child's");
}

/// Flushes `writer` past its retired generations: a write, every compaction and rewrite its root offers, then two
/// more cuts so that no retained root names what they replaced.
async fn drain(cell: &Cell, inc: Uuid, writer: &mut MultiDatabase, key: u8) {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    writer.transact(&put(key, i64::from(key), "drain")).await.unwrap();
    writer.flush().await.unwrap();
    let root = writer.job_root().unwrap();
    let mut requests = cell.storage.compaction_requests(inc, root).await.unwrap();
    requests.extend(cell.storage.rewrite_requests(inc, root).await.unwrap());
    for request in requests {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            writer.accept_job(JobReply::Built(built)).await.unwrap();
        }
    }
    for key in [key + 1, key + 2] {
        writer.transact(&put(key, i64::from(key), "drain")).await.unwrap();
        writer.flush().await.unwrap();
    }
}

/// A parent that forked a child, which then moved off the parent's generation without applying any notice, and then
/// erased a row and drained its own files: only the child's unapplied notice still needs the retired generation.
async fn erased_after_a_fork() -> (Cell, MultiDatabase, MultiDatabase, rtdb_store::DatabaseKeys, i64) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let keys = parent.stream.keys.clone();
    parent.transact(&put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.rotate_keys().await.unwrap();
    drain(&cell, CHILD, &mut child, 10).await;

    parent.transact(&erase(3, 1)).await.unwrap();
    let deadline = parent.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").unreadable_by.0;
    drain(&cell, DATABASE, &mut parent, 20).await;
    (cell, parent, child, keys, deadline)
}

#[tokio::test]
async fn an_erased_generation_outlives_its_own_drain_until_every_descendant_applies_its_notice() {
    let (cell, mut parent, mut child, keys, deadline) = erased_after_a_fork().await;
    cell.at(deadline + 1_000_000);
    assert_eq!(parent.reclaim_keys().await.unwrap().retired_generation, None,
        "the parent's files drained, but the child has not applied the notice the generation seals");
    assert!(!keys.destroyed(1).await.unwrap());

    child.reclaim_keys().await.unwrap();
    child.retained_root(None).await.unwrap();
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1), "once the child applied it, the generation goes before the erasure deadline");
    assert!(reclaimed.forced_unreadable.is_empty());
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_rotation_with_no_notice_is_not_held_by_a_parked_child() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let keys = parent.stream.keys.clone();
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.rotate_keys().await.unwrap();
    child.transact(&erase(3, 1)).await.unwrap();
    child.finish_key_rotation().await.unwrap();
    drain(&cell, CHILD, &mut child, 10).await;
    child.retained_root(None).await.unwrap();
    child.park().await.unwrap();

    let deadline = parent.rotate_keys().await.unwrap().unreadable_by.0;
    drain(&cell, DATABASE, &mut parent, 20).await;
    assert!(parent.notice_laggards(None).await.unwrap().is_empty(), "the parent wrote no notice");
    cell.at(deadline + 1_000_000);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1), "the parked child holds nothing the generation seals");
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_notice_holds_only_the_generation_that_seals_it() {
    let (_cell, parent, _child, _keys, _deadline) = erased_after_a_fork().await;
    assert_eq!(parent.notice_laggards(Some(1)).await.unwrap(), [CHILD].into(), "the erase's notice is sealed under the retired generation");
    assert!(parent.notice_laggards(Some(2)).await.unwrap().is_empty(), "no notice is sealed under the current one");
}

#[derive(Default)]
struct Wakes(std::sync::Mutex<Vec<(Uuid, crate::WakeReason)>>);
impl crate::DescendantWaker for Wakes {
    fn wake(&self, inc: Uuid, reason: crate::WakeReason) { self.0.lock().unwrap().push((inc, reason)); }
}

#[tokio::test]
async fn a_lagging_descendant_is_woken_at_most_once_per_notice_cadence() {
    let (cell, mut parent, _child, _keys, deadline) = erased_after_a_fork().await;
    let wakes = Arc::new(Wakes::default());
    parent.options.waker = Some(wakes.clone());
    cell.at(deadline - 2_000_000);
    parent.reclaim_keys().await.unwrap();
    parent.reclaim_keys().await.unwrap();
    assert_eq!(*wakes.0.lock().unwrap(), [(CHILD, crate::WakeReason::ErasureNotice)], "one wake within the cadence");
    cell.at(deadline - 2_000_000 + 60_000_000);
    parent.reclaim_keys().await.unwrap();
    assert_eq!(wakes.0.lock().unwrap().len(), 2, "a laggard still lagging after the cadence is woken again");
}

#[tokio::test]
async fn park_hands_the_control_plane_the_erasure_deadline_and_the_next_wake_and_storage_folds_the_same_after_a_crash() {
    use crate::{Obligation, ObligationReason};
    let (cell, mut parent, _child, _keys, deadline) = erased_after_a_fork().await;
    let folded = cell.reader(DATABASE).await.obligations().await.unwrap();
    let parked = parent.park().await.unwrap();
    assert_eq!(folded.obligations, parked.obligations.obligations, "a crash leaves the control plane what an orderly park would have");
    assert!(folded.through <= parked.obligations.through, "the park folds at a later head than the storage fold before it");
    let erasure = rtdb_index::fold_meta::destroy_by(Timestamp(deadline + 60_000_000)).0;
    assert!(parked.obligations.obligations.contains(&Obligation { at: Timestamp(erasure), reason: ObligationReason::ErasureDeadline }));
    assert!(parked.obligations.obligations.contains(&Obligation { at: Timestamp(deadline), reason: ObligationReason::RetirementDeadline }));
    assert!(parked.obligations.obligations.iter().any(|obligation| obligation.reason == ObligationReason::WakeLaggards && obligation.at.0 <= erasure),
        "the child that has not applied the notice is woken again before the deadline");

    let quiet = Cell::new();
    quiet.create(DATABASE).await;
    let mut writer = quiet.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "nothing owed")).await.unwrap();
    assert!(writer.park().await.unwrap().obligations.obligations.is_empty());
}

/// A durable stub of the control plane's due items: the last set armed for each database, which outlives any holder.
#[derive(Default)]
struct DueItems {
    armed: std::sync::Mutex<std::collections::BTreeMap<Uuid, crate::ObligationSet>>,
    failing: std::sync::atomic::AtomicBool,
}

impl crate::ObligationSink for DueItems {
    fn arm(&self, database: Uuid, set: &crate::ObligationSet) -> futures::future::BoxFuture<'_, Result<()>> {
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
    fn set(&self, database: Uuid) -> Option<crate::ObligationSet> {
        self.armed.lock().unwrap().get(&database).cloned()
    }

    fn armed(&self, database: Uuid) -> Vec<crate::Obligation> {
        self.set(database).map(|set| set.obligations).unwrap_or_default()
    }

    fn at(&self, database: Uuid, reason: crate::ObligationReason) -> Option<i64> {
        self.armed(database).into_iter().find(|obligation| obligation.reason == reason).map(|obligation| obligation.at.0)
    }
}

#[tokio::test]
async fn an_erase_is_acknowledged_only_after_the_control_plane_holds_its_erasure_deadline() {
    use crate::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    writer.transact(&erase(2, 1)).await.unwrap();
    let armed = due.at(DATABASE, ObligationReason::ErasureDeadline).expect("the erase's reply waits for the armed deadline");
    let deadline = writer.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").unreadable_by.0;
    assert_eq!(armed, rtdb_index::fold_meta::destroy_by(Timestamp(deadline + 60_000_000)).0);
    assert_eq!(due.set(DATABASE), Some(writer.obligations().await.unwrap()), "the sink holds the full set, not a delta");
}

#[tokio::test]
async fn an_erase_whose_obligations_fail_to_arm_is_still_acknowledged_and_the_next_reclaim_pass_arms_them() {
    use crate::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    due.failing.store(true, Ordering::SeqCst);
    writer.options.obligation_sink = Some(due.clone());
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    let receipt = writer.transact(&erase(2, 1)).await.expect("the committed erase is acknowledged");
    assert!(matches!(receipt.erasure, Some(Erasure::Armed { .. })), "the erase committed: {:?}", receipt.erasure);
    assert!(due.armed(DATABASE).is_empty());

    due.failing.store(false, Ordering::SeqCst);
    writer.reclaim_keys().await.unwrap();
    assert!(due.at(DATABASE, ObligationReason::ErasureDeadline).is_some(), "the next reclaim pass arms what the erase owes");
    assert_eq!(due.set(DATABASE), Some(writer.obligations().await.unwrap()));
}

#[tokio::test]
async fn an_erasure_deadline_armed_at_commit_outlives_its_holder_and_a_holder_woken_when_it_fires_destroys_the_generation() {
    use crate::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    writer.transact(&erase(2, 1)).await.unwrap();
    let retired = writer.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").generation - 1;
    drop(writer);

    let fires = due.at(DATABASE, ObligationReason::ErasureDeadline).expect("the stub holds the erasure deadline");
    cell.at(fires);
    let mut woken = cell.writer(DATABASE, 2).await;
    woken.reclaim_keys().await.unwrap();
    assert!(keys.destroyed(retired).await.unwrap(), "the erasure deadline destroys the retired generation");
    assert!(woken.obligations().await.unwrap().obligations.is_empty(), "the woken holder settles what the database owed");
}

#[tokio::test]
async fn a_later_fold_of_the_obligations_has_a_through_no_lower_than_an_earlier_one_across_a_takeover() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let due = Arc::new(DueItems::default());
    writer.options.obligation_sink = Some(due.clone());
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    let before = writer.obligations().await.unwrap();
    writer.transact(&erase(2, 1)).await.unwrap();
    let armed = due.set(DATABASE).expect("the erase armed its set");
    assert!(armed.through > before.through, "the erase's set is folded at a later head");
    drop(writer);

    let folded = cell.reader(DATABASE).await.obligations().await.unwrap();
    assert!(folded.through >= armed.through, "storage folds at the head the holder left");
    let mut successor = cell.writer(DATABASE, 2).await;
    successor.options.obligation_sink = Some(due.clone());
    let taken = successor.obligations().await.unwrap();
    assert!(taken.through >= folded.through, "the successor's folds order after its predecessor's");
    successor.transact(&put(3, 3, "after the takeover")).await.unwrap();
    assert!(successor.obligations().await.unwrap().through > taken.through);
    successor.reclaim_keys().await.unwrap();
    assert!(due.set(DATABASE).expect("the reclaim pass armed").through >= taken.through);
}

#[tokio::test]
async fn a_park_right_after_an_erase_hands_over_its_erasure_deadline() {
    use crate::{Obligation, ObligationReason};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    writer.transact(&erase(2, 1)).await.unwrap();
    let deadline = writer.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").unreadable_by.0;
    let parked = writer.park().await.unwrap();
    assert!(parked.obligations.obligations.contains(&Obligation { at: rtdb_index::fold_meta::destroy_by(Timestamp(deadline + 60_000_000)), reason: ObligationReason::ErasureDeadline }));
}

#[tokio::test]
async fn a_rotation_that_crashed_before_recording_its_deadline_is_owed_from_storage_no_later_than_that_deadline() {
    use crate::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    let tenure = writer.authority().unwrap();
    writer.begin_key_rotation(tenure).await.unwrap();
    drop(writer);

    let owed = cell.reader(DATABASE).await.obligations().await.unwrap().obligations;
    let at = |reason| owed.iter().find(|obligation| obligation.reason == reason).map(|obligation| obligation.at.0);
    assert!(at(ObligationReason::FinishRotation).is_some(), "the control plane wakes the database to record the deadline");
    let floor = at(ObligationReason::ErasureDeadline).expect("the erasure deadline is owed before it is recorded");

    let mut successor = cell.writer(DATABASE, 2).await;
    let deadline = successor.finish_key_rotation().await.unwrap().expect("the successor finished the rotation").unreadable_by.0;
    let erasure = successor.park().await.unwrap().obligations.obligations.into_iter()
        .find(|obligation| obligation.reason == ObligationReason::ErasureDeadline).expect("the recorded deadline").at.0;
    assert_eq!(erasure, rtdb_index::fold_meta::destroy_by(Timestamp(deadline + 60_000_000)).0);
    assert!(floor <= erasure, "the deadline owed before it was recorded is never later than the recorded one");
}

#[tokio::test]
async fn at_the_erasure_deadline_a_generation_goes_whatever_notice_a_descendant_has_not_applied() {
    let (cell, mut parent, _child, keys, deadline) = erased_after_a_fork().await;
    cell.at(deadline + 61_000_000);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1));
    assert_eq!(reclaimed.forced_unreadable, [CHILD], "the child that never applied the notice is reported");
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_grandchild_applies_its_grandparents_notice_and_a_fork_after_the_erase_does_not_reapply_it() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    const LATE: Uuid = Uuid::from_u128(0x523456789abcdef0123456789abcdef0);
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    let (child_at, child_root) = child.retained_root(None).await.unwrap();
    child.fork(rtdb_lineage::Inc(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;
    assert_eq!(applied(&grandchild, DATABASE), at, "the grandchild inherits the child's cursor for the parent");

    let erased = parent.transact(&erase(3, 1)).await.unwrap().basis.position();
    grandchild.reclaim_keys().await.unwrap();
    assert_eq!(applied(&grandchild, DATABASE), erased, "the grandchild applies the parent's notice itself");

    parent.transact(&put(4, 4, "after the erase")).await.unwrap();
    let (late_at, late_root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(LATE), late_at).await.unwrap();
    cell.child(DATABASE, late_at, late_root).await;
    let mut late = cell.writer(LATE, 1).await;
    late.reclaim_keys().await.unwrap();
    assert_eq!(applied(&late, DATABASE), late_at, "a fork after the erase holds no copy of the rows, so it skips the notice");
}

#[tokio::test]
async fn a_fork_childs_rewrite_moves_its_inherited_files_to_its_own_generation_so_the_parent_destroys_its_own_cleanly() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let parent_keys = parent.stream.keys.clone();
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let child_keys = child.stream.keys.clone();
    child.transact(&put(2, 2, "child")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let sealed = |writer: &MultiDatabase| writer.state().transactions.head().catalog.fold().sealed_keys().collect::<Vec<_>>();
    assert_eq!(sealed(&child), [parent_keys.name(1), child_keys.name(1)], "the inherited file counts under the parent's generation");

    let request = cell.storage.rewrite_requests(CHILD, child.job_root().unwrap()).await.unwrap().remove(0);
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the child's root offers the inherited file");
    assert_eq!(child.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    child.rotate_keys().await.unwrap();
    for key in [3, 6] {
        child.transact(&put(key, key, "after")).await.unwrap();
        child.flush().await.unwrap().expect("live rows are due");
    }
    let (_, newest) = child.state().announces.clone().unwrap();
    assert!(newest.announce.keys.iter().all(|key| key.domain == crate::head::incarnation(CHILD)),
        "the child's files and, after its own rotation, its pages name only its own generations");
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the inherited row reads from the child's copy");

    let receipt = parent.rotate_keys().await.unwrap();
    for key in [4, 5] {
        parent.transact(&put(key, key, "parent")).await.unwrap();
        parent.retained_root(None).await.unwrap();
    }
    cell.at(receipt.unreadable_by.0 + 61_000_000);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert!(!reclaimed.forced_unreadable.contains(&CHILD), "the child no longer names the parent's generation");
}

#[tokio::test]
async fn a_fork_child_that_did_not_rewrite_by_the_erasure_deadline_is_reported_and_its_inherited_files_are_erased() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let keys = parent.stream.keys.clone();
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    child.retained_root(None).await.unwrap();

    let receipt = parent.rotate_keys().await.unwrap();
    cell.at(receipt.unreadable_by.0 + 61_000_000);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1), "the deadline destroys the generation the child still names");
    assert!(reclaimed.forced_unreadable.contains(&CHILD), "the child is reported as made unreadable");
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_rewrite_drains_the_retired_generation_and_key_reclamation_then_destroys_it() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let receipt = writer.rotate_keys().await.unwrap();
    writer.transact(&put(2, 2, "after")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");

    let requests = cell.storage.rewrite_requests(DATABASE, writer.job_root().unwrap()).await.unwrap();
    assert!(matches!(&requests[..], [request] if matches!(&request.job, JobKind::Rewrite { files, .. } if files.len() == 1)),
        "the one file sealed under the retired generation is offered");
    let built = crate::domain::DomainJobs(&cell.storage).build(&requests[0], &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the rewrite");
    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    writer.transact(&put(3, 3, "drained")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let (_, newest) = writer.state().announces.clone().unwrap();
    assert_eq!(newest.announce.keys, [keys.name(2)], "nothing the new root reaches is sealed under the retired generation");
    assert!(cell.storage.rewrite_requests(DATABASE, writer.job_root().unwrap()).await.unwrap().is_empty());

    cell.at(receipt.unreadable_by.0 + 61_000_000);
    let reclaimed = writer.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1));
    assert!(reclaimed.forced_unreadable.is_empty(), "no registered root named the drained generation at its deadline");
    assert!(keys.destroyed(1).await.unwrap());
    assert!(writer.tx_status(&[1; 16]).await.is_ok(), "the rewritten rows still read");

    let unit_key = |generation| {
        let (store, key) = (cell.store.clone(), rtdb_storage::sealing::unit_keys::unit_key_object(keys.name(generation)).unwrap());
        async move { store.head(&key).await.is_ok() }
    };
    for step in 1..=3 {
        cell.at(receipt.unreadable_by.0 + 61_000_000 + step * 61_000_000);
        collect_all(&cell).await;
    }
    assert!(!unit_key(1).await, "collection removes the destroyed generation's unit key once no walked root names it");
    assert!(unit_key(2).await);
}

#[tokio::test]
async fn an_idle_database_drains_a_retired_generation_with_no_user_write() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let through = writer.state().announces.clone().unwrap().1.announce.through;
    let cut = writer.head().cut();
    let receipt = writer.rotate_keys().await.unwrap();

    let requests = cell.storage.rewrite_requests(DATABASE, writer.job_root().unwrap()).await.unwrap();
    let built = crate::domain::DomainJobs(&cell.storage).build(&requests[0], &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the rewrite");
    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    let (_, newest) = writer.state().announces.clone().unwrap();
    assert!(newest.announce.through > through, "the job pass announces the catalog alone, through the head");
    assert_eq!(writer.head().cut(), cut, "no user write was flushed");
    assert_eq!(newest.announce.keys, [keys.name(2)], "it names the rewrite and the re-sealed pages, and nothing under the retired generation");
    assert!(cell.storage.root_registered(DATABASE, newest.announce.through.0, newest.announce.root).await.unwrap());

    cell.at(receipt.unreadable_by.0 + 61_000_000);
    assert_eq!(writer.reclaim_keys().await.unwrap().retired_generation, Some(1));
    assert!(keys.destroyed(1).await.unwrap());
    assert_eq!(writer.head().cut(), cut, "no user write was flushed");
    assert!(writer.tx_status(&[1; 16]).await.is_ok(), "the rows read through files and pages drained to the new generation");
    let mut reader = cell.reader(DATABASE).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "a follower opens the catalog-only root");
}

#[tokio::test]
async fn a_follower_opened_from_a_catalog_only_root_after_a_definition_folds_it_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let declared = writer.transact(&ttl(2, 1_000_000)).await.unwrap();
    assert!(matches!(declared.outcome, rtdb_tx::transact::Outcome::Then), "{declared:?}");
    let tenure = writer.authority().unwrap();
    writer.announce_catalog(tenure).await.unwrap().expect("the definition moved the image past the newest root");
    let (_, newest) = writer.state().announces.clone().unwrap();
    assert!(newest.announce.through.0 >= declared.basis.position(), "the catalog-only root covers the definition");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().cut(), writer.head().cut());
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest(),
        "the follower folds the definition once, from the root alone");
    let ttl_at = |database: &MultiDatabase| database.head().meta
        .definition_at(&table(), database.head().cut().system_time).and_then(|definition| definition.ttl_micros);
    assert_eq!(ttl_at(&follower), Some(1_000_000));

    writer.transact(&put(3, 3, "after")).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.tx_status(&[3; 16]).await.is_ok(), "the journal after the root replays onto it");
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest());
}

#[tokio::test]
async fn a_catalog_only_root_is_not_cut_over_unflushed_rows_and_the_flush_root_covers_them() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    writer.transact(&ttl(2, 1_000_000)).await.unwrap();
    writer.transact(&put(3, 3, "live")).await.unwrap();
    writer.transact(&ttl(4, 2_000_000)).await.unwrap();
    let tenure = writer.authority().unwrap();
    let newest = writer.state().announces.clone().unwrap().1.announce;
    assert_eq!(writer.announce_catalog(tenure).await.unwrap(), None, "a live row keeps the catalog-only root uncut");
    assert_eq!(writer.state().announces.clone().unwrap().1.announce, newest);

    writer.park().await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.head().live().last_writes().is_empty(), "the follower opens from the parked root alone");
    assert!(follower.tx_status(&[3; 16]).await.is_ok(), "the write is in the root's files");
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest());
}

#[tokio::test]
async fn roots_with_equal_images_at_different_positions_both_replay() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let mut follower = cell.reader(DATABASE).await;
    let tenure = writer.authority().unwrap();
    let mut roots = Vec::new();
    for id in [7u8, 8] {
        writer.hold_journal([id; 16], Lsn(1), None).await.unwrap();
        let through = rtdb_types::kernel::Pos(writer.state().coordinates.position(writer.state().head).unwrap());
        let meta = Arc::clone(&writer.head().meta);
        writer.announce_root(tenure, through, &meta).await.unwrap();
        roots.push(writer.state().announces.clone().unwrap().1.announce);
    }
    assert_eq!(roots[0].root, roots[1].root, "a hold leaves the image unchanged");
    assert!(roots[0].through < roots[1].through);

    follower.refresh().await.unwrap();
    let newest = follower.state().announces.clone().unwrap().1.announce;
    assert_eq!((newest.through, newest.root), (roots[1].through, roots[1].root), "the follower folds both as new roots");
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest());
    let mut reopened = cell.reader(DATABASE).await;
    assert!(reopened.tx_status(&[1; 16]).await.is_ok(), "a residence opens from the later root");
}

#[tokio::test]
async fn a_fork_from_a_catalog_only_root_inherits_the_definition_since_the_last_flush() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    parent.flush().await.unwrap().expect("live rows are due");
    let declared = parent.transact(&ttl(2, 1_000_000)).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    assert!(at >= declared.basis.position(), "the retained root covers the definition");
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();

    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let head = child.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000));
    assert!(child.tx_status(&[1; 16]).await.is_ok());
}

#[tokio::test]
async fn writes_commit_while_a_cut_uploads_and_a_follower_from_its_root_has_every_acknowledged_write() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "frozen")).await.unwrap();
    let tenure = writer.authority().unwrap();
    let upload = writer.begin_cut(tenure, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let cut = writer.state().cut.clone().expect("the FlushCut folded");
    let prefix = writer.stream.read(Lsn(1)).await.unwrap();
    assert_eq!(prefix.records.last().map(|(lsn, _)| lsn.0), Some(cut.at));
    let chain = prefix.records.iter().fold(
        rtdb_fold::digest::chain_seed(crate::head::incarnation(DATABASE)),
        |chain, (_, bytes)| rtdb_fold::digest::chain_link(chain, rtdb_fold::digest::stored_frame_digest(bytes)),
    );

    writer.transact(&put(2, 2, "during the upload")).await.expect("a write commits while the cut uploads");
    let declared = writer.transact(&ttl(3, 1_000_000)).await.unwrap();
    assert!(declared.basis.position() > cut.at, "the definition follows the cut");
    let uploaded = upload.upload().await.unwrap();
    writer.finish_cut(tenure, uploaded).await.unwrap().expect("the cut is announced");
    let (_, newest) = writer.state().announces.clone().unwrap();
    assert_eq!(newest.announce.through.0, cut.at, "a data root is the state at its FlushCut");
    assert_eq!(newest.announce.t_through, cut.meta.head().system_time);
    assert_eq!(newest.announce.chain, chain);
    assert!(writer.state().cut.is_none());
    assert!(writer.tx_status(&[2; 16]).await.is_ok(), "the write after the cut stays live");
    writer.transact(&put(4, 4, "after")).await.unwrap();

    let mut follower = cell.reader(DATABASE).await;
    for key in [1u8, 2, 4] {
        assert!(follower.tx_status(&[key; 16]).await.is_ok(), "the follower has write {key}");
    }
    let head = follower.head();
    assert_eq!(head.meta.definition_at(&table(), head.cut().system_time).and_then(|definition| definition.ttl_micros),
        Some(1_000_000), "the definition after the cut folds once, from the journal");
    assert_eq!(head.image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest());
}

#[tokio::test]
async fn a_writer_that_stopped_between_a_cuts_publications_and_its_announce_is_succeeded_with_no_loss() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "published")).await.unwrap();
    let tenure = writer.authority().unwrap();
    let upload = writer.begin_cut(tenure, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    writer.transact(&put(2, 2, "live")).await.unwrap();
    let uploaded = upload.upload().await.unwrap();
    writer.append_group(tenure, uploaded.publications).await.unwrap();
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    assert!(successor.state().cut.is_some(), "the successor replays the unannounced cut");
    successor.flush().await.unwrap().expect("the successor announces the cut it resumed");
    assert!(successor.state().cut.is_none());
    let mut follower = cell.reader(DATABASE).await;
    assert!(follower.tx_status(&[1; 16]).await.is_ok(), "the published row is in the root's files");
    assert!(follower.tx_status(&[2; 16]).await.is_ok(), "the later row replays from the journal");
}

#[tokio::test]
async fn a_derived_publication_waits_for_the_cut_in_progress_and_lands_after_its_announce() {
    use rtdb_maintenance::jobs::{JobBuilder, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    writer.rotate_keys().await.unwrap();
    let requests = cell.storage.rewrite_requests(DATABASE, writer.job_root().unwrap()).await.unwrap();
    let built = crate::domain::DomainJobs(&cell.storage).build(&requests[0], &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the rewrite");

    writer.transact(&put(2, 2, "cut")).await.unwrap();
    let tenure = writer.authority().unwrap();
    let upload = writer.begin_cut(tenure, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    let JobReply::Built(record) = built else { panic!("a built job") };
    assert_eq!(writer.publish_derived(record.clone()).await.unwrap_err().code, "rtdb/cut-in-progress");
    let uploaded = upload.upload().await.unwrap();
    writer.finish_cut(tenure, uploaded).await.unwrap().expect("the cut is announced");
    assert_eq!(writer.publish_derived(record).await.unwrap(), rtdb_index::catalog::Decision::Applied);

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest());
}

#[tokio::test]
async fn admission_counts_the_rows_a_stalled_upload_holds() {
    let cell = Cell::with_limits(Limits { unannounced_bytes: 256 << 10, l0_files_per_table: 64 });
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let text = "x".repeat(16 << 10);
    let mut key = 0u8;
    loop {
        key += 1;
        match writer.transact(&put(key, i64::from(key), &text)).await {
            Ok(_) => {}
            Err(error) => {
                assert_eq!(error.code, "rtdb/overloaded-unannounced-bytes");
                break;
            }
        }
        assert!(key < 200, "admission refuses before U is exceeded");
    }
    let tenure = writer.authority().unwrap();
    let _stalled = writer.begin_cut(tenure, flush::Trigger::Park).await.unwrap().expect("live rows are due");
    assert_eq!(writer.transact(&put(key, i64::from(key), &text)).await.unwrap_err().code,
        "rtdb/overloaded-unannounced-bytes", "the frozen rows still count against U while their upload is stalled");
    assert!(writer.unannounced.unannounced() <= 256 << 10);
}

#[tokio::test]
async fn a_continuous_writer_through_the_pipeline_still_cuts_and_a_follower_has_every_write() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let database = Arc::new(tokio::sync::Mutex::new(writer));
    let pipeline = crate::WritePipeline::start(Arc::clone(&database));
    for key in 1..=40u8 {
        pipeline.transact(put(key, i64::from(key), "continuous")).await.unwrap();
    }
    assert!(database.lock().await.state().announces.is_some(), "cuts ran between the groups with no explicit flush");
    let mut follower = cell.reader(DATABASE).await;
    for key in 1..=40u8 {
        assert!(follower.tx_status(&[key; 16]).await.is_ok(), "the follower has write {key}");
    }
}

#[tokio::test]
async fn a_compaction_submitted_while_a_cut_uploads_under_a_continuous_writer_waits_in_the_slot_and_lands_within_two_cuts() {
    use rtdb_index::DerivedPublisher;
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "compacted")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let root = writer.job_root().expect("an announced root");
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed L0 file is offered for compaction");
    let compaction = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");

    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    writer.upload_gate = Some(Arc::clone(&gate));
    let database = Arc::new(tokio::sync::Mutex::new(writer));
    let pipeline = Arc::new(crate::WritePipeline::start(Arc::clone(&database)));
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
            if let Some(cut) = database.lock().await.state().cut.clone() {
                break cut;
            }
            tokio::task::yield_now().await;
        }
    }).await.expect("the continuous writer's first group begins a cut");
    let head_at_cut = database.lock().await.state().head;
    let outputs = compaction.publication().outputs.iter().map(|output| output.name).collect::<Vec<_>>();
    let published = |database: &MultiDatabase| {
        let catalog = Arc::clone(&database.state().transactions.head().catalog);
        let outputs = outputs.clone();
        async move { catalog.tries(&table()).await.unwrap().files().iter().any(|file| outputs.contains(&file.object.name)) }
    };
    let held = Arc::clone(&database.lock().await.waiting_held);

    let submitted = {
        let pipeline = Arc::clone(&pipeline);
        tokio::spawn(async move { pipeline.publish_derived(compaction).await })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while held.load(Ordering::SeqCst) == 0 || database.lock().await.state().head <= head_at_cut {
            tokio::task::yield_now().await;
        }
    }).await.expect("the compaction reaches the waiting slot while writes commit");
    {
        let database = database.lock().await;
        assert_eq!(held.load(Ordering::SeqCst), 1, "the slot holds the compaction while the cut uploads");
        assert!(!published(&database).await, "the compaction's Publish waits for the cut's Announce");
        assert_eq!(database.state().cut.as_ref().map(|pending| pending.at), Some(cut.at), "the cut stays pending");
        assert!(database.state().head > head_at_cut, "writes go on committing while the cut uploads");
    }

    gate.add_permits(2);
    let decision = tokio::time::timeout(Duration::from_secs(10), submitted).await
        .expect("the compaction lands once the cut is announced").unwrap().unwrap();
    assert_eq!(decision, rtdb_index::catalog::Decision::Applied);
    assert_eq!(held.load(Ordering::SeqCst), 0, "the gap after the Announce empties the slot");
    assert!(published(&*database.lock().await).await, "the compaction's outputs are in the catalog");
    let announced = database.lock().await.state().announces.clone().unwrap().1.announce.through.0;
    assert!(announced >= cut.at, "the cut the compaction waited for is announced, with at most one more let through");

    gate.add_permits(1 << 16);
    tokio::time::timeout(Duration::from_secs(30), writes).await.expect("the writer finishes").unwrap();
}

#[tokio::test]
async fn a_follower_opened_from_a_root_folds_the_store_holds_before_it_and_plans_under_the_holders_horizon_once_promoted() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    cell.at(500_000);
    writer.transact(&put(9, 9, "before the hold")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    cell.at(1_000_000);
    let held = writer.transact(&put(1, 1, "held")).await.unwrap().basis;
    let reply = writer.store_version_hold([7; 32], StoreVersionHoldRequest::Retain {
        basis: held, expires_at: Timestamp(1_000_000 + 600_000_000), change_history: false,
    }).await.unwrap();
    assert!(matches!(reply, StoreVersionHoldReply::Held(_)));
    for key in 2..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.transact(&put(key, 1, "superseding")).await.unwrap();
        writer.flush().await.unwrap().expect("live rows are due");
    }
    let horizon = writer.state().compaction_horizon();
    assert!(horizon < Timestamp(2_000_000), "the hold keeps the horizon below the held version's successor");
    assert!(horizon < writer.history_floor());
    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.state().compaction_horizon(), horizon, "the newest root carries the hold taken before it");
    drop(follower);
    drop(writer);

    let promoted = cell.writer(DATABASE, 2).await;
    assert_eq!(promoted.state().compaction_horizon(), horizon);
    let root = promoted.job_root().expect("an announced root");
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed files are offered for compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new())
        .await.unwrap().expect("the root offers the job");
    assert!(built.publication().horizon.is_none_or(|planned| planned <= horizon),
        "the promoted holder's compaction keeps every version a read at the held basis sees");
}

#[tokio::test]
async fn holder_and_worker_publish_a_compaction_under_the_horizon_the_holder_planned() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    for key in 1..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.transact(&put(key, 1, "superseded")).await.unwrap();
        writer.flush().await.unwrap().expect("live rows are due");
    }
    let root = writer.job_root().expect("an announced root");
    assert_eq!(root.horizon, writer.state().compaction_horizon());
    assert!(root.compaction_horizon().is_some(), "the narrowed window put the floor above the first versions");
    let request = cell.storage.compaction_requests(DATABASE, root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the flushed files are offered for compaction");
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let built = worker.build(&request, &cancellation).await.unwrap().expect("the root offers the job");
    let again = worker.build(&request, &cancellation).await.unwrap().expect("a second worker builds the same job");
    let planned = |record: &rtdb_format::PublishRecord| rtdb_types::kernel::Publication { outputs: Vec::new(), ..record.publication().clone() };
    assert_eq!(planned(&built), planned(&again), "two builds of one request differ only in their fresh output names");
    assert_eq!(built.publication().horizon, root.compaction_horizon(), "the publication records the horizon it was planned under");
    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    assert_eq!(cell.reader(DATABASE).await.state().compaction_horizon(), writer.state().compaction_horizon(),
        "a follower folds the same horizon its holder checked the publication against");
}

#[tokio::test]
async fn a_worker_builds_a_compaction_at_the_holders_root_and_a_lost_build_is_collected() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "compacted")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");

    let root = writer.job_root().expect("an announced root");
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
        .map(|output| rtdb_store::ObjectKey::new(rtdb_format::keys::published_object_key(output.name).unwrap()).unwrap())
        .collect::<Vec<_>>();
    let (published, abandoned) = (objects(&built), objects(&lost));
    assert!(published.iter().all(|key| !abandoned.contains(key)), "each build writes under fresh names");

    assert_eq!(writer.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    let stale = writer.accept_job(JobReply::Built(lost.clone())).await.unwrap();
    assert!(stale.is_some_and(|decision| decision != rtdb_index::catalog::Decision::Applied),
        "the same job's second result is an outcome, not a second publication: {stale:?}");
    assert_eq!(writer.accept_job(JobReply::NotOffered).await.unwrap(), None);

    writer.transact(&put(2, 2, "announces the compaction")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    collect_all(&cell).await;
    for key in &abandoned { assert!(cell.store.get(key).await.is_ok(), "{key}'s tenure may still publish it"); }

    writer.park().await.unwrap();
    let successor = cell.writer(DATABASE, 2).await;
    for key in &published { assert!(cell.store.get(key).await.is_ok(), "{key} is reachable from the new root"); }
    for key in &abandoned { assert!(cell.store.get(key).await.is_err(), "{key} no root reaches goes once its tenure ends"); }
    let reader = cell.reader(DATABASE).await;
    assert_eq!(reader.head().cut(), successor.head().cut());
}

#[tokio::test]
async fn a_file_a_descendants_root_reaches_survives_its_parents_retirement() {
    use rtdb_maintenance::jobs::{JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    parent.flush().await.unwrap().expect("live rows are due");
    let inherited = current_files(&parent).await;
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(3, 3, "child only")).await.unwrap();
    child.park().await.unwrap();
    parent.reclaim_keys().await.unwrap();
    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none(), "the child's own root released the pin");

    let job_root = parent.job_root().expect("an announced root");
    let request = cell.storage.compaction_requests(DATABASE, job_root).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table()))
        .expect("the inherited L0 file is offered for compaction");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap()
        .expect("the root offers the job");
    assert_eq!(parent.accept_job(JobReply::Built(built)).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    for key in 2..=3 {
        announce_root(&mut parent, key).await;
    }
    let named = current_files(&parent).await;
    assert!(inherited.iter().all(|file| !named.contains(file)), "the parent's roots retired the inherited file");

    collect_all(&cell).await;
    for file in &inherited {
        assert!(cell.store.get(file).await.is_ok(), "the child's root reaches {file}");
    }
    let mut reader = cell.reader(CHILD).await;
    assert!(reader.tx_status(&[1; 16]).await.is_ok(), "the child still reads what it inherited");

    cell.storage.dispose(CHILD).await.unwrap();
    for file in &inherited {
        assert!(cell.store.get(file).await.is_err(), "once the child goes, nothing current reaches {file}");
    }
}

#[tokio::test]
async fn a_root_reads_as_registered_until_its_registration_is_gone() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "first")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let root = writer.job_root().expect("a flushed holder has an announced root");
    assert!(cell.storage.root_registered(DATABASE, root.through, root.digest).await.unwrap());
    assert!(!cell.storage.root_registered(DATABASE, root.through + 1, root.digest).await.unwrap(), "another position is another root");
    crate::domain::unregister_roots(cell.store.as_ref(), DATABASE).await.unwrap();
    assert!(!cell.storage.root_registered(DATABASE, root.through, root.digest).await.unwrap());
}

#[tokio::test]
async fn concurrent_collectors_of_one_database_delete_nothing_reachable() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=4 {
        announce_root(&mut writer, key).await;
    }
    let (first, second) = futures::join!(cell.storage.collect_db(DATABASE), cell.storage.collect_db(DATABASE));
    first.unwrap();
    second.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    for key in 1..=4 {
        assert!(reader.tx_status(&[key; 16]).await.is_ok(), "row {key}'s file and pages survive both passes");
    }
    for file in current_files(&writer).await {
        assert!(cell.store.get(&file).await.is_ok(), "{file} the current root names survives both passes");
    }
}

/// Every published object `writer`'s head catalog names.
async fn current_files(writer: &MultiDatabase) -> Vec<rtdb_store::ObjectKey> {
    let catalog = std::sync::Arc::clone(&writer.state().transactions.head().catalog);
    let mut files = Vec::new();
    let tables: Vec<_> = catalog.tables().cloned().collect();
    for table in tables {
        for descriptor in catalog.tries(&table).await.unwrap().descriptors() {
            for name in descriptor.object_names() {
                files.push(rtdb_store::ObjectKey::new(rtdb_format::keys::published_object_key(name).unwrap()).unwrap());
            }
        }
    }
    files
}

/// A writer whose one flushed root is registered, with the files that root reaches.
async fn flushed(cell: &Cell) -> (MultiDatabase, crate::domain::RegisteredRoot, Vec<rtdb_store::ObjectKey>) {
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "rooted")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let files = cell.store.list(Some(&rtdb_store::ObjectKey::new("~objects").unwrap())).await.unwrap()
        .into_iter().map(|object| object.key).collect::<Vec<_>>();
    assert!(!files.is_empty(), "the cut wrote its files");
    let announce = writer.state().announces.clone().unwrap().1.announce;
    (writer, (announce.through.0, announce.root, announce.keys), files)
}

async fn present(cell: &Cell, files: &[rtdb_store::ObjectKey]) -> bool {
    for file in files {
        if cell.store.get(file).await.is_err() { return false; }
    }
    true
}

async fn register(cell: &Cell, writer: &MultiDatabase, roots: Vec<crate::domain::RegisteredRoot>) {
    let epoch = writer.authority().unwrap().epoch;
    crate::domain::register_roots(cell.store.as_ref(), DATABASE, epoch, roots, None, Vec::new()).await.unwrap();
}

#[tokio::test]
async fn a_deregistered_root_leaves_nothing_behind_in_the_registry() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (writer, root, _files) = flushed(&cell).await;
    register(&cell, &writer, vec![root.clone()]).await;
    assert!(!crate::domain::named_generations(cell.store.as_ref()).await.unwrap().is_empty());

    register(&cell, &writer, Vec::new()).await;
    assert!(!cell.storage.root_registered(DATABASE, root.0, root.1).await.unwrap());
    assert!(crate::domain::named_generations(cell.store.as_ref()).await.unwrap().is_empty(), "no tombstone names its keys");
}

#[tokio::test]
async fn the_history_floor_trails_the_newest_root_by_the_default_window_on_holder_and_follower() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert_eq!(writer.history_floor(), Timestamp::MIN, "with no root, every version is live");
    let mut flushed_through = Vec::new();
    for key in [1, 2] {
        writer.transact(&put(key, i64::from(key), "flushed")).await.unwrap();
        writer.flush().await.unwrap().expect("live rows are due");
        flushed_through.push(writer.state().announces.clone().unwrap().1.announce.t_through);
    }
    assert!(flushed_through[0] < flushed_through[1]);
    let window = i64::try_from(crate::DEFAULT_HISTORY_WINDOW.as_micros()).unwrap();
    let floor = Timestamp(flushed_through[1].0 - window);
    assert_eq!(writer.history_floor(), floor);
    assert_eq!(cell.reader(DATABASE).await.history_floor(), floor, "a follower reads the same floor");
}

/// Puts a row and flushes it, announcing a root through it.
async fn announce_root(writer: &mut MultiDatabase, key: u8) {
    writer.transact(&put(key, i64::from(key), "flushed")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
}

#[tokio::test]
async fn narrowing_the_window_raises_the_floor_and_evicts_and_widening_never_lowers_it() {
    let limits = rtdb_index::fold_meta::FoldMetaLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in [1, 2] {
        writer.transact(&ttl(key, u64::from(key) * 1_000_000)).await.unwrap();
        announce_root(&mut writer, key + 10).await;
    }
    let refused = writer.transact(&ttl(3, 3_000_000)).await.unwrap();
    let rtdb_tx::transact::Outcome::Refused { error } = &refused.outcome else { panic!("{refused:?}") };
    assert_eq!(error.code, "rtdb/definition-history-full", "under the default window no definition is below the floor");
    let wide = writer.history_floor();

    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    assert_eq!(writer.history_floor(), wide, "a window moves the floor only at the next root");
    announce_root(&mut writer, 13).await;
    let narrow = writer.history_floor();
    assert!(narrow > wide, "narrowing the window raises the floor");
    let evicting = writer.transact(&ttl(4, 4_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx::transact::Outcome::Then), "{evicting:?}");
    assert_eq!(writer.head().meta.definition_at(&table(), narrow).and_then(|definition| definition.ttl_micros), Some(2_000_000),
        "the definition in force at the raised floor is kept");

    writer.set_history_window(crate::MAX_HISTORY_WINDOW).await.unwrap();
    announce_root(&mut writer, 14).await;
    assert_eq!(writer.history_floor(), narrow, "widening the window does not lower the floor");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor(), narrow);
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest(),
        "a follower folds the same floor and the same definitions");
}

#[tokio::test]
async fn a_history_window_survives_failover_and_trim_and_a_follower_reads_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    assert_eq!(first.history_window(), Duration::ZERO);
    let refused = first.set_history_window(crate::MAX_HISTORY_WINDOW + Duration::from_micros(1)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.multi/history-window");
    assert_eq!(first.history_window(), Duration::ZERO, "a refused window appends nothing");

    let window = Duration::from_secs(60 * 60);
    first.set_history_window(window).await.unwrap();
    assert_eq!(first.history_window(), window);
    let set_at = first.state().head;
    for key in [1, 2] {
        first.transact(&put(key, i64::from(key), "after")).await.unwrap();
        first.flush().await.unwrap().unwrap();
    }
    assert!(first.retained_floor().is_some_and(|floor| floor > set_at), "the window's record is trimmed");
    assert_eq!(cell.reader(DATABASE).await.history_window(), window, "a follower reads the holder's window");

    let mut second = cell.writer(DATABASE, 2).await;
    assert_eq!(second.history_window(), window, "the root carries the window across the failover");
    second.set_history_window(crate::MAX_HISTORY_WINDOW).await.unwrap();
    let mut follower = cell.reader(DATABASE).await;
    follower.refresh().await.unwrap();
    assert_eq!(follower.history_window(), crate::MAX_HISTORY_WINDOW, "a follower replays the record past its root");
}

#[tokio::test]
async fn a_disposed_incarnations_files_go_in_the_next_pass() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, root, files) = flushed(&cell).await;
    collect_all(&cell).await;
    cell.storage.dispose(DATABASE).await.unwrap();
    assert!(!cell.storage.root_registered(DATABASE, root.0, root.1).await.unwrap());

    collect_all(&cell).await;
    assert!(!present(&cell, &files).await, "no grace keeps them; a read still on the root restarts or holds a lease");
    assert!(incarnation_objects(&cell, DATABASE).await.is_empty(), "the same pass sweeps the incarnation's prefixes");
}

/// What is left under `inc`'s own prefixes that disposal sweeps: its registry, catalog pages, journal and database
/// objects, and ledgers. Unit keys are not swept.
async fn incarnation_objects(cell: &Cell, inc: Uuid) -> Vec<rtdb_store::ObjectKey> {
    let incarnation: String = crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut left = Vec::new();
    for prefix in [format!("roots/{}", inc.simple()), format!("catalog/{incarnation}"), format!("~rtdb-v1/{}", inc.simple()),
        format!("db/{inc}"), format!("data/test/ledger/{}", inc.simple())]
    {
        left.extend(cell.store.list(Some(&rtdb_store::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
    }
    left
}

#[tokio::test]
async fn disposal_never_destroys_an_incarnations_unit_keys() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    let incarnation: String = crate::head::incarnation(DATABASE).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let keys = rtdb_store::ObjectKey::new(format!("unit-keys/{incarnation}")).unwrap();
    let before = cell.store.list(Some(&keys)).await.unwrap().len();
    cell.at(1_000_000);
    cell.storage.dispose(DATABASE).await.unwrap();
    cell.at(1_000_000 + 120_000_010);
    collect_all(&cell).await;
    assert_eq!(cell.storage.collect_disposed(DATABASE).await.unwrap(), crate::DisposalProgress::Gone);
    assert_eq!(cell.store.list(Some(&keys)).await.unwrap().len(), before, "a fork descendant may still read under them");
}

#[tokio::test]
async fn collecting_a_disposed_incarnation_is_gone_once_no_child_needs_its_pins() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let (_writer, _root, _files) = flushed(&cell).await;
    assert_eq!(cell.storage.collect_disposed(DATABASE).await.unwrap_err().code, "rtdb/not-disposed");
    assert!(!incarnation_objects(&cell, DATABASE).await.is_empty());

    cell.storage.dispose(DATABASE).await.unwrap();
    assert_eq!(cell.storage.collect_disposed(DATABASE).await.unwrap(), crate::DisposalProgress::Gone, "no tombstone to wait out");
    assert!(incarnation_objects(&cell, DATABASE).await.is_empty());
    assert_eq!(cell.storage.collect_disposed(DATABASE).await.unwrap(), crate::DisposalProgress::Gone, "a repeat finds it gone");
}

#[tokio::test]
async fn collection_prunes_the_sessions_whose_leases_lapsed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let _writer = cell.writer(DATABASE, 1).await;
    let root = |through| rtdb_storage::reclaim::key_ledger::LeasedRoot { inc: DATABASE, through, digest: [0; 32] };
    for (session, expires) in [([1; 16], 100), ([2; 16], 10_000)] {
        cell.storage.ledger(DATABASE).await.unwrap().lease(session, rtdb_storage::reclaim::key_ledger::SessionLease {
            expires: Timestamp(expires), roots: [root(expires as u64)].into(), keys: Default::default(),
        }).await.unwrap();
    }
    cell.at(100 + 5);
    collect_all(&cell).await;
    let ledger = cell.storage.ledger(DATABASE).await.unwrap();
    assert_eq!(ledger.leased_roots(Timestamp(0)).await.unwrap(), [root(10_000)].into(),
        "only the lease that lapsed, by the drift margin too, is pruned");
}

#[tokio::test]
async fn a_timed_store_decision_is_admitted_only_while_signed_time_precedes_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let cutoff = rtdb_types::TimedJournalCutoff::new(Timestamp(120), [9; 32]).unwrap();
    let signed = |lower, upper| cell.stamps.sign(&[(lower, upper)]);

    signed(95, 100);
    assert!(writer.admit_timed(Timestamp(100), cutoff).await.is_ok(), "only the decision's own witness can find it late");
    signed(100, 110);
    assert_eq!(writer.admit_timed(Timestamp(100), cutoff).await.unwrap_err().code, "rtdb.clock/decision-late");
    signed(90, 99);
    assert_eq!(writer.admit_timed(Timestamp(130), cutoff).await.unwrap_err().code, "rtdb.clock/decision-late");
}

#[tokio::test]
async fn a_revoked_custody_group_is_destroyed_once_no_root_or_live_session_needs_its_key() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.transact(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    writer.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    let key = vault.generation(group);
    let lease = rtdb_storage::reclaim::key_ledger::SessionLease { expires: Timestamp(1_000), roots: Default::default(), keys: [key].into() };
    cell.storage.ledger(DATABASE).await.unwrap().lease([9; 16], lease).await.unwrap();

    writer.retained_root(None).await.unwrap();
    assert!(vault.check_readable(group).await.is_ok(), "a live session lease keeps the key");
    assert_eq!(writer.reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default());

    cell.at(1_000);
    assert_eq!(writer.reclaim_keys().await.unwrap().custody_groups, vec![group], "the lease expired");
    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view");
    assert_eq!(writer.reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default(), "a repeat finds it settled");
}

#[tokio::test]
async fn a_revoked_custody_groups_key_is_destroyed_at_its_legal_deadline_despite_a_live_session() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = writer.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    writer.transact(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    writer.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    let key = vault.generation(group);
    let lease = rtdb_storage::reclaim::key_ledger::SessionLease { expires: Timestamp(i64::MAX), roots: Default::default(), keys: [key].into() };
    cell.storage.ledger(DATABASE).await.unwrap().lease([9; 16], lease).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let (_, destroy_by) = writer.head().meta.custody_destroy_by().find(|(id, _)| *id == group).expect("the revocation's deadline");

    cell.at(destroy_by.0 - 1);
    assert_eq!(writer.reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default(), "before its deadline the session keeps the key");
    cell.at(destroy_by.0);
    let reclaimed = writer.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.custody_groups, vec![group]);
    assert_eq!(reclaimed.forced_unreadable, vec![DATABASE]);
    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view");
    assert_eq!(cell.forced.calls(), [(DATABASE, key.generation, vec![DATABASE])]);
}

/// A parent with custody group `[5; 16]` and rows, and the fork child of its retained root.
async fn custody_after_a_fork() -> (Cell, MultiDatabase, MultiDatabase, Vec<u8>) {
    let group = [5; 16];
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    parent.token_authority().custody_vault().create(group).await.unwrap();
    parent.transact(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    let sealed = parent.token_authority().custody_vault().seal(group, [9; 32], b"protected").await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let child = cell.writer(CHILD, 1).await.with_row_custody().unwrap();
    (cell, parent, child, sealed)
}

#[tokio::test]
async fn a_forced_custody_destroy_reports_an_unpinned_child_and_its_grandchild_that_still_read_the_group() {
    const GRANDCHILD: Uuid = Uuid::from_u128(0x523456789abcdef0123456789abcdef0);
    let group = [5; 16];
    let (cell, mut parent, mut child, _) = custody_after_a_fork().await;
    let (child_at, child_root) = child.retained_root(None).await.unwrap();
    child.fork(rtdb_lineage::Inc(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await.with_row_custody().unwrap();
    grandchild.retained_root(None).await.unwrap();

    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    let (_, destroy_by) = parent.head().meta.custody_destroy_by().find(|(id, _)| *id == group).expect("the revocation's deadline");
    cell.at(destroy_by.0);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.custody_groups, vec![group]);
    assert!(parent.head().meta.fork_pins().all(|(pinned, _)| pinned != *CHILD.as_bytes()), "the child registered a root, so its pin is released");
    for descendant in [CHILD, GRANDCHILD] {
        assert!(reclaimed.forced_unreadable.contains(&descendant), "{descendant} still reads the group: {:?}", reclaimed.forced_unreadable);
    }
}

fn custody_vault(writer: &MultiDatabase) -> rtdb_crypt::CustodyVault {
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
    let group = [5; 16];
    let (cell, parent, mut child, sealed) = custody_after_a_fork().await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");
    let inventory_sha256 = child.head().meta.custody_inventory(group).unwrap().sha256;
    child.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    assert!(!child.head().meta.custody_group_live(group).unwrap(), "the child's reads refuse the group's rows at once");

    child.retained_root(None).await.unwrap();
    cell.at(1_000_000);
    assert!(child.reclaim_keys().await.unwrap().custody_groups.is_empty(), "the child does not own the key");
    assert_eq!(&custody_vault(&parent).open(group, [9; 32], &sealed).await.unwrap().bytes[..], b"protected");
    assert!(parent.head().meta.custody_group_live(group).unwrap());

    let tainted = |writer: &MultiDatabase| {
        let catalog = Arc::clone(&writer.state().transactions.head().catalog);
        async move { catalog.tries(&table()).await.unwrap().tainted().filter(|tainted| *tainted).count() }
    };
    assert!(tainted(&child).await > 0, "the revocation taints the child's files that may hold the group's rows");
    assert_eq!(child.head().meta.revoked_inherited_custody().collect::<Vec<_>>(), [group]);
    let worker = crate::domain::DomainJobs(&cell.storage);
    let cancellation = tokio_util::sync::CancellationToken::new();
    for request in cell.storage.compaction_requests(CHILD, child.job_root().unwrap()).await.unwrap() {
        if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
            child.accept_job(rtdb_maintenance::jobs::JobReply::Built(built)).await.unwrap();
        }
    }
    assert_eq!(tainted(&child).await, 0, "the erasure rewrite wrote the group's versions in the child's files as deletes");
}

#[tokio::test]
async fn a_parents_revocation_leaves_the_child_unable_to_read_what_it_inherited() {
    let group = [5; 16];
    let (cell, mut parent, mut child, sealed) = custody_after_a_fork().await;
    child.retained_root(None).await.unwrap();
    let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
    parent.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    parent.retained_root(None).await.unwrap();
    cell.at(1_000_000);
    assert_eq!(parent.reclaim_keys().await.unwrap().custody_groups, vec![group]);
    let refused = custody_vault(&child).open(group, [9; 32], &sealed).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/erased-under-view");
}

#[tokio::test]
async fn a_grant_anchored_by_an_earlier_tenure_survives_failover_and_trim_and_settles_once_destroyed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    let vault = first.token_authority().custody_vault();
    vault.create(group).await.unwrap();
    first.transact(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = first.head().meta.custody_inventory(group).unwrap().sha256;
    first.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    let lease = rtdb_storage::reclaim::key_ledger::SessionLease { expires: Timestamp(1_000), roots: Default::default(), keys: [vault.generation(group)].into() };
    cell.storage.ledger(DATABASE).await.unwrap().lease([9; 16], lease).await.unwrap();

    first.retained_root(None).await.unwrap();
    assert_eq!(first.reclaim_keys().await.unwrap(), crate::ReclaimedKeys::default(), "a live session lease keeps the key");
    assert_eq!(first.head().meta.anchored_grants(), 1, "the grant is anchored before the ledger is asked");
    let anchored_at = first.state().head;
    for key in [7, 8] {
        first.transact(&put(key, i64::from(key), "after")).await.unwrap();
        first.flush().await.unwrap().unwrap();
    }
    assert!(first.retained_floor().is_some_and(|floor| floor > anchored_at), "the anchor's record is trimmed");

    let mut second = cell.writer(DATABASE, 2).await.with_row_custody().unwrap();
    assert_eq!(second.head().meta.anchored_grants(), 1, "the root carries the anchor across the failover");
    cell.at(1_000);
    assert_eq!(second.reclaim_keys().await.unwrap().custody_groups, vec![group]);
    assert_eq!(vault.check_readable(group).await.unwrap_err().code, "rtdb/erased-under-view");
    assert_eq!(second.head().meta.anchored_grants(), 0, "settlement prunes the anchor");
}

#[tokio::test]
async fn a_flush_past_the_erasure_deadline_destroys_the_retired_generation() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    assert!(crate::domain::named_generations(cell.store.as_ref()).await.unwrap().contains(&keys.name(1)),
        "the registry reports the generation a registered root names");
    let receipt = writer.rotate_keys().await.unwrap();
    cell.at(receipt.unreadable_by.0 + 61_000_000);

    for key in [2, 3] {
        writer.transact(&put(key, key, "after")).await.unwrap();
        writer.retained_root(None).await.unwrap();
    }
    assert!(keys.destroyed(1).await.unwrap(), "the flush past the erasure deadline destroyed it, drained or not");
    assert_eq!(cell.forced.calls(), [(DATABASE, 1, vec![DATABASE])],
        "the flush's pass tells the observer once of the incarnation whose root still named it");
}

#[tokio::test]
async fn a_generation_its_roots_did_not_drain_by_the_erasure_deadline_is_destroyed_and_its_namers_reported() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    writer.transact(&put(1, 1, "before")).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let receipt = writer.rotate_keys().await.unwrap();
    assert_eq!(writer.reclaim_keys().await.unwrap().retired_generation, None, "the deadline has not passed");

    cell.at(receipt.unreadable_by.0 + 61_000_000);
    let reclaimed = writer.reclaim_keys().await.unwrap();
    assert_eq!(reclaimed.retired_generation, Some(1), "reachability does not postpone the destruction past the deadline");
    assert_eq!(reclaimed.forced_unreadable, [DATABASE], "the incarnation whose root still named it is reported");
    assert_eq!(cell.forced.calls(), [(DATABASE, 1, vec![DATABASE])], "the observer is told once, with the pass's list");
    assert!(keys.destroyed(1).await.unwrap());
}

#[test]
fn a_journal_format_floor_above_this_node_redirects() {
    let above = u64::from(rtdb_format::FORMAT_VERSION) + 1;
    let refusal = crate::FormatFloor::require(above).unwrap_err();
    assert_eq!(crate::InstallRefusal::of(&refusal).map(crate::InstallRefusal::code), Some("rtdb.fold/format-unsupported"));
    assert_eq!(refusal.context.get("format-floor"), Some(&above.into()));
    assert!(crate::FormatFloor::require(u64::MAX).is_err(), "a floor past u32 is above every build");
    assert!(crate::FormatFloor::require(rtdb_format::FORMAT_VERSION.into()).is_ok());
}

#[tokio::test]
async fn an_accepted_format_floor_reaches_the_root() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let version = u64::from(rtdb_format::FORMAT_VERSION);
    writer.append_control(writer.authority().unwrap(), Record::FormatFloor { version }).await.unwrap();
    writer.retained_root(None).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    assert_eq!(u64::from(reader.head().meta.format_floor()), version);
}

fn table() -> TableRef {
    TableRef::new("public", "docs")
}

fn ttl(key: u8, micros: u64) -> Transact {
    request(key, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Ttl(Some(micros)) })
}

#[tokio::test]
async fn holder_and_follower_evict_the_same_definitions_from_the_folded_floor_whatever_the_clock() {
    let limits = rtdb_index::fold_meta::FoldMetaLimits { definitions_per_table: 2, ..Default::default() };
    let cell = Cell::with_fold_meta_limits(Limits { unannounced_bytes: 64 << 20, l0_files_per_table: 64 }, limits);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.set_history_window(Duration::from_micros(1)).await.unwrap();
    let mut key = 0u8;
    for round in 1..=5u64 {
        key += 1;
        let declared = writer.transact(&ttl(key, round * 1_000_000)).await.unwrap();
        assert!(matches!(declared.outcome, rtdb_tx::transact::Outcome::Then), "{declared:?}");
        // The roots after each definition raise the folded floor past it, so the next definition may evict its predecessor.
        for _ in 0..2 {
            key += 1;
            writer.transact(&put(key, i64::from(key), "flushed")).await.unwrap();
            writer.flush().await.unwrap().expect("live rows are due");
        }
    }
    let floor = writer.history_floor();
    let head = writer.head();
    assert_eq!(head.meta.definition_at(&table(), floor).and_then(|definition| definition.ttl_micros), Some(5_000_000),
        "a read at the floor resolves the definition in force there");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor(), floor);
    assert_eq!(follower.head().image().unwrap().fold_digest(), writer.head().image().unwrap().fold_digest(),
        "a follower opened from the newest root folds the same image and the same definitions");

    let evicting = writer.transact(&ttl(key + 1, 6_000_000)).await.unwrap();
    assert!(matches!(evicting.outcome, rtdb_tx::transact::Outcome::Then), "{evicting:?}");
    cell.at(1_000_000_000_000);
    let refused = writer.transact(&ttl(key + 2, 7_000_000)).await.unwrap();
    let rtdb_tx::transact::Outcome::Refused { error } = &refused.outcome else { panic!("{refused:?}") };
    assert_eq!(error.code, "rtdb/definition-history-full", "no clock moves the floor: only announced roots do");
    assert_eq!(writer.history_floor(), floor);
}

fn request(key: u8, op: Op) -> Transact {
    Transact {
        custody_request_digest: None,
        request_memory: None,
        key: vec![key; 16],
        require: vec![],
        window: Window::default(),
        guards: vec![],
        ops: vec![op],
        otherwise: vec![],
        requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> Transact {
    request(
        key,
        Op::Put {
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        },
    )
}


async fn tls_identity(authority: &Arc<rtdb_identity::FakeAuthority>, cell: &str) -> rtdb_identity::NodeIdentity {
    let subject = rtdb_identity::Subject {
        node: rtdb_identity::NodeId(Uuid::new_v4()), scope: rtdb_identity::Scope::new(cell, "pool").unwrap(),
        role: rtdb_identity::Role::Node,
    };
    rtdb_identity::NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
}

struct Workers(Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>);
#[async_trait::async_trait]
impl crate::WorkerDirectory for Workers {
    async fn workers(&self, _: &crate::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> { Ok(self.0.clone()) }
}

#[tokio::test]
async fn a_holder_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused() {
    use rtdb_identity::{Role, admit_any, admit_roles};
    use rtdb_maintenance::jobs::{JobKind, JobReply, JobRequest, JobRoot};
    let cell = Cell::new();
    let authority = rtdb_identity::FakeAuthority::new(Arc::new(rtdb_identity::SystemClock), Duration::from_secs(3600)).unwrap();
    let (worker, holder, stranger) = (tls_identity(&authority, "cell").await, tls_identity(&authority, "cell").await,
        tls_identity(&authority, "other").await);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let workers = || Arc::new(Workers(vec![(worker.node(), listener.local_addr().unwrap())]));
    let (holder_jobs, stranger_jobs) = (
        crate::JobDispatcher::new(cell.storage.clone(), workers(), holder.client_config(admit_roles("cell", &[Role::Node])).unwrap()),
        crate::JobDispatcher::new(cell.storage.clone(), workers(), stranger.client_config(admit_any()).unwrap()),
    );
    let cancellation = tokio_util::sync::CancellationToken::new();
    let served = tokio::spawn({
        let (storage, cancellation) = (cell.storage.clone(), cancellation.clone());
        let tls = worker.server_config(admit_roles("cell", &[Role::Node])).unwrap();
        async move { storage.serve_jobs(listener, tls, cancellation).await }
    });
    let request = JobRequest {
        incarnation: *DATABASE.as_bytes(), root: JobRoot { through: 1, digest: [0; 32], generation: 1, horizon: Timestamp::MIN, epoch: 1 },
        job: JobKind::Compaction { table: table(), output: "unplanned".into() },
    };
    assert!(matches!(holder_jobs.dispatch(request.clone()).await.unwrap(), Some(JobReply::NotOffered)),
        "the worker answers a holder of its cell");
    assert!(stranger_jobs.dispatch(request).await.unwrap().is_none(), "the worker refuses a peer of another cell");
    cancellation.cancel();
    served.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_worker_builds_a_derived_artefact_at_the_holders_root_and_the_holder_records_it_once() {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "history")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");

    let root = writer.job_root().expect("an announced root");
    let cancellation = tokio_util::sync::CancellationToken::new();
    let request = cell.storage.artefact_requests(DATABASE, root, &cancellation).await.unwrap().into_iter()
        .find(|request| matches!(&request.job, JobKind::Artefact { kind, table: offered, .. }
            if kind == rtdb_format::entity_history::KIND && *offered == table()))
        .expect("the flushed trie lacks its entity history");
    let built = crate::domain::DomainJobs(&cell.storage).build(&request, &cancellation).await.unwrap()
        .expect("the root offers the artefact");
    assert!(built.is_derived(), "an artefact job publishes a derived file");
    assert_eq!(writer.accept_job(JobReply::Built(built.clone())).await.unwrap(), Some(rtdb_index::catalog::Decision::Applied));
    let again = writer.accept_job(JobReply::Built(built)).await.unwrap();
    assert!(again.is_some_and(|decision| decision != rtdb_index::catalog::Decision::Applied), "{again:?}");
}

#[tokio::test]
async fn a_notice_of_100k_subjects_streams_into_the_mask_a_page_at_a_time() {
    use rtdb_maintenance::{EraseMask, Erased, ErasedSource};
    use rtdb_types::{Iid, kernel::Pos};
    const SUBJECTS: i64 = 100_000;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, -1, "registers the table")).await.unwrap();
    writer.flush().await.unwrap().expect("live rows are due");
    let keyed = rtdb_types::LineageKeys::for_tests().table(&table());
    writer.write_erasure_notice(7, (0..SUBJECTS).map(|id| (table(), keyed.of(&EntityId::Integer(id)))).collect()).await.unwrap();

    let erasures: Arc<dyn ErasedSource> = Arc::new(cell.storage.erasures(DATABASE, &writer.state().transactions.head().catalog).unwrap());
    let erases = erasures.erases(&table(), Pos(0), Pos(7)).await.unwrap().expect("the notice is readable");
    let pages = u32::try_from(usize::try_from(SUBJECTS).unwrap().div_ceil(notices::NOTICE_PAGE_SUBJECTS)).unwrap();
    assert_eq!(erases, [Erased { at: Pos(7), pages }]);
    let page_bytes = notices::NOTICE_PAGE_SUBJECTS * size_of::<Iid>();
    let memory = rtdb_types::MemoryBudget::new(page_bytes);
    let mask = EraseMask::new(Pos(7), table(), erases, erasures);
    let mut cursor = mask.cursor(&memory);
    let mut iids: Vec<Iid> = (0..SUBJECTS).map(|id| keyed.of(&EntityId::Integer(id))).collect();
    iids.sort_unstable();
    let mut masked = 0;
    for chunk in iids.chunks(10_000) {
        masked += cursor.latest(chunk).await.unwrap().len();
    }
    assert_eq!(masked, iids.len(), "no subject cap: every erased subject is masked");
    assert!(memory.peak_bytes() <= page_bytes, "the mask holds one notice page at a time");
}

const SUBJECT: &str = "x-erasure-subject-5f1c9a0e";
const SUBJECT_VALUE: &str = "x-erasure-value-b7e2049d";

fn holds_subject(bytes: &[u8]) -> bool {
    [SUBJECT.as_bytes(), SUBJECT_VALUE.as_bytes()].iter()
        .any(|needle| bytes.windows(needle.len()).any(|window| window == *needle))
}

fn put_subject(key: u8, flush: usize) -> Transact {
    let mut transact = put(key, i64::from(key) + 1_000, "kept");
    let Op::Put { rows, .. } = &mut transact.ops[0] else { unreachable!() };
    rows.push(Row {
        id: EntityId::String(SUBJECT.into()),
        valid: None,
        custody_group: None,
        protected_columns: Vec::new(),
        custody_payload: None,
        cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(format!("{SUBJECT_VALUE}-{flush}"))))]),
    });
    transact
}

/// Writes the subject in three flushes, so that it lands in several files and catalog pages; the positions of its
/// writes.
async fn write_subject(writer: &mut MultiDatabase, key: u8) -> Vec<u64> {
    let mut positions = Vec::new();
    for flush in 0..3 {
        positions.push(writer.transact(&put_subject(key + flush, usize::from(flush))).await.unwrap().basis.position());
        writer.flush().await.unwrap().expect("live rows are due");
    }
    positions
}

/// Every object of the cell: none holds the subject in the clear, none that still opens holds it, and every unit sealed
/// under a generation in `destroyed` refuses `rtdb/unit-erased`. Reports how many units still open.
async fn assert_store_erased(cell: &Cell, keys: &rtdb_store::DatabaseKeys, destroyed: &[rtdb_types::kernel::KeyName]) -> usize {
    use rtdb_storage::sealing::{unit::UnitHeader, unit_keys::UnitKeys, unit_store::{UnitStore, is_unit}};
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let unit_keys = UnitKeys::new(Arc::clone(&raw), Arc::clone(keys.service()), rtdb_types::MemoryBudget::new(1 << 20));
    let units = UnitStore::new(Arc::clone(&raw), Arc::new(unit_keys));
    let mut opened = 0;
    for object in raw.list(None).await.unwrap() {
        let sealed = raw.get(&object.key).await.unwrap();
        assert!(!holds_subject(&sealed), "{} holds the subject in the clear", object.key);
        if !is_unit(&object.key) { continue; }
        let sealed_under = UnitHeader::parse(&object.key, &sealed).unwrap().key;
        match units.get(&object.key).await {
            Ok(plaintext) => {
                assert!(!destroyed.contains(&sealed_under), "{} opens under a destroyed generation", object.key);
                assert!(!holds_subject(&plaintext), "{} holds the subject", object.key);
                opened += 1;
            }
            Err(error) => {
                assert!(destroyed.contains(&sealed_under), "{} fails to open under a live generation: {error}", object.key);
                assert_eq!(Anomaly::from(error).code, "rtdb/unit-erased");
            }
        }
    }
    opened
}

/// Every retained journal record of `writer`, read through the journal as an archive copy holds the same bytes: each
/// of `subject_writes` fails to open, and no record that opens holds the subject.
async fn assert_journal_erased(writer: &MultiDatabase, subject_writes: &[u64]) {
    let head = writer.stream.head().await.unwrap();
    let mut from = writer.state().journal_floor;
    let mut refused = std::collections::BTreeSet::new();
    while from <= head {
        let page = writer.stream.read(from).await.unwrap();
        assert!(!page.records.is_empty());
        for (lsn, bytes) in page.records {
            assert!(!holds_subject(&bytes), "journal record {} holds the subject in the clear", lsn.0);
            match writer.stream.keys.open(rtdb_crypt::Context::Journal { lsn: lsn.0 }, &bytes).await {
                Ok(plaintext) => {
                    assert_eq!(plaintext.generation.domain, crate::head::incarnation(writer.options.database),
                        "a journal record opens under its incarnation's unit-key domain");
                    assert!(!holds_subject(&plaintext.bytes), "journal record {} holds the subject", lsn.0);
                }
                Err(error) => {
                    assert_eq!((error.category, error.code.as_str()), (AnomalyCategory::Forbidden, "rtdb/unit-erased"),
                        "journal record {} fails other than by erasure", lsn.0);
                    refused.insert(writer.state().coordinates.position(lsn).unwrap());
                }
            }
            from = Lsn(lsn.0 + 1);
        }
    }
    for position in subject_writes.iter().filter(|position| **position >= writer.state().coordinates.position(writer.state().journal_floor).unwrap()) {
        assert!(refused.contains(position), "the retained write of the subject at {position} still opens");
    }
}

/// Erases the subject from `writer`, finishes the rotation, rewrites every tainted file under the mask and drains the
/// retired generation, then destroys it at its deadline. Returns the deadline.
async fn erase_subject_and_destroy(cell: &Cell, inc: Uuid, writer: &mut MultiDatabase, key: u8) -> i64 {
    writer.transact(&request(key, Op::Erase { table: table(), ids: vec![EntityId::String(SUBJECT.into())], permit_digest: None })).await.unwrap();
    let deadline = writer.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").unreadable_by.0;
    for round in 0..3 {
        drain(cell, inc, writer, key + 10 + round * 3).await;
    }
    deadline
}

#[tokio::test]
async fn an_erased_subjects_bytes_are_gone_from_every_object_and_journal_record_once_its_generation_is_destroyed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    assert_eq!(keys.name(1), rtdb_types::kernel::KeyName { domain: crate::head::incarnation(DATABASE), generation: 1 },
        "the journal seals each record under the same (incarnation, generation) key as the incarnation's unit keys");
    let writes = write_subject(&mut writer, 1).await;

    let deadline = erase_subject_and_destroy(&cell, DATABASE, &mut writer, 4).await;
    cell.at(deadline + 61_000_000);
    writer.reclaim_keys().await.unwrap();
    assert!(keys.destroyed(1).await.unwrap(), "the deadline destroyed the retired generation");

    assert!(assert_store_erased(&cell, &keys, &[keys.name(1)]).await > 0, "the rows the erase spared still open");
    assert_journal_erased(&writer, &writes).await;
    assert!(writer.tx_status(&[1; 16]).await.is_ok(), "the kept rows still read");
}

#[tokio::test]
async fn an_erase_after_a_fork_leaves_neither_prefix_holding_the_subject_once_both_generations_are_destroyed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let parent_keys = parent.stream.keys.clone();
    let writes = write_subject(&mut parent, 1).await;
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    let child_keys = child.stream.keys.clone();
    child.transact(&put(30, 30, "child")).await.unwrap();
    child.flush().await.unwrap().expect("live rows are due");

    let parent_deadline = erase_subject_and_destroy(&cell, DATABASE, &mut parent, 4).await;
    child.reclaim_keys().await.unwrap();
    assert!(applied(&child, DATABASE) > at, "the child applied the parent's notice");
    let child_deadline = child.finish_key_rotation().await.unwrap().expect("the applied notice's erase rotated the child").unreadable_by.0;
    for round in 0..3 {
        drain(&cell, CHILD, &mut child, 40 + round * 3).await;
    }

    cell.at(parent_deadline.max(child_deadline) + 61_000_000);
    let reclaimed = parent.reclaim_keys().await.unwrap();
    assert!(reclaimed.forced_unreadable.is_empty(), "the child rewrote its copies before the parent's deadline");
    child.reclaim_keys().await.unwrap();
    assert!(parent_keys.destroyed(1).await.unwrap() && child_keys.destroyed(1).await.unwrap());

    let destroyed = [parent_keys.name(1), child_keys.name(1)];
    assert_store_erased(&cell, &parent_keys, &destroyed).await;
    assert_journal_erased(&parent, &writes).await;
    assert_journal_erased(&child, &[]).await;
    assert!(child.tx_status(&[30; 16]).await.is_ok(), "the child's own rows still read");
}

fn legal_deadline(writer: &MultiDatabase, erase: u64) -> Timestamp {
    match writer.state().transactions.head().meta.erase_by(erase) {
        rtdb_index::fold_meta::EraseBy::Due(deadline) => deadline,
        other => panic!("the erase at {erase} has no open legal deadline: {other:?}"),
    }
}

fn owed(obligations: &[crate::Obligation], reason: crate::ObligationReason) -> Option<i64> {
    obligations.iter().find(|obligation| obligation.reason == reason).map(|obligation| obligation.at.0)
}

#[tokio::test]
async fn an_erasers_generation_is_destroyed_at_the_legal_deadline_when_its_rotation_would_land_later() {
    use crate::ObligationReason;
    let cell = Cell::with_retired_generation_grace(rtdb_index::fold_meta::LEGAL_ERASURE_BOUND * 2);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    writer.transact(&put(1, 1, "erased")).await.unwrap();
    let receipt = writer.transact(&erase(2, 1)).await.unwrap();
    let erase_by = legal_deadline(&writer, receipt.basis.position());
    let bound = i64::try_from(rtdb_index::fold_meta::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    assert_eq!(erase_by, Timestamp(receipt.system_time.0 + bound), "the erase's recorded system time plus the legal bound");
    let unreadable_by = writer.finish_key_rotation().await.unwrap().expect("the erase rotated the generation").unreadable_by.0;
    assert!(unreadable_by + bound * 2 > erase_by.0, "the rotation's own erasure deadline would land after the legal one");
    assert_eq!(writer.erasure_deadline(rtdb_types::kernel::Pos(receipt.basis.position())).unwrap(), erase_by);
    let destroy_at = rtdb_index::fold_meta::destroy_by(erase_by);
    assert_eq!(owed(&writer.obligations().await.unwrap().obligations, ObligationReason::ErasureDeadline), Some(destroy_at.0));

    cell.at(destroy_at.0 - 1);
    writer.reclaim_keys().await.unwrap();
    assert!(!keys.destroyed(1).await.unwrap(), "the destroy time has not come, and a retained root still names the generation");
    cell.at(destroy_at.0);
    assert_eq!(writer.reclaim_keys().await.unwrap().retired_generation, Some(1), "destroyed a unit-key lease and the margin ahead of the legal deadline");
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_live_session_delays_a_clean_generation_destroy_but_not_the_one_at_its_erasure_deadline() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let keys = writer.stream.keys.clone();
    write_subject(&mut writer, 1).await;
    let lease = rtdb_storage::reclaim::key_ledger::SessionLease { expires: Timestamp(i64::MAX), roots: Default::default(), keys: [keys.name(1)].into() };
    cell.storage.ledger(DATABASE).await.unwrap().lease([9; 16], lease).await.unwrap();
    let deadline = erase_subject_and_destroy(&cell, DATABASE, &mut writer, 4).await;

    cell.at(deadline);
    writer.reclaim_keys().await.unwrap();
    assert!(!keys.destroyed(1).await.unwrap(), "before the erasure deadline the live session delays the destroy");
    cell.at(deadline + 60_000_000);
    assert_eq!(writer.reclaim_keys().await.unwrap().retired_generation, Some(1), "the erasure deadline destroys it regardless");
    assert!(keys.destroyed(1).await.unwrap());
}

#[tokio::test]
async fn a_node_that_cached_a_generation_reads_it_as_erased_by_the_erasure_deadline_of_a_forced_destroy_on_another() {
    use rtdb_storage::sealing::{
        plaintext_cache::{PageLock, PlaintextCache, PlaintextCacheConfig}, unit::UnitHeader, unit_keys::UnitKeys,
        unit_store::{UnitStore, is_unit},
    };
    struct Granted;
    impl PageLock for Granted {
        fn lock(&self, _: &[u8]) -> std::io::Result<()> { Ok(()) }
        fn unlock(&self, _: &[u8]) {}
    }
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut node_a = cell.writer(DATABASE, 1).await;
    let keys = node_a.stream.keys.clone();
    node_a.transact(&put(1, 1, "erased")).await.unwrap();
    node_a.retained_root(None).await.unwrap();
    let receipt = node_a.rotate_keys().await.unwrap();

    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let start = std::time::Instant::now();
    let time = Arc::clone(&cell.time);
    let unit_keys = UnitKeys::new(Arc::clone(&raw), Arc::clone(keys.service()), rtdb_types::MemoryBudget::new(1 << 20))
        .with_clock(Arc::new(move || start + Duration::from_micros(time.load(Ordering::SeqCst).unsigned_abs())));
    let config = PlaintextCacheConfig { memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
    let cache = PlaintextCache::enable(&config, rtdb_types::MemoryBudget::new(1 << 20), Arc::new(Granted)).unwrap()
        .expect("the lock is granted");
    let node_b = UnitStore::new(Arc::clone(&raw), Arc::new(unit_keys)).with_plaintext_cache(Arc::clone(&cache));
    let mut units = Vec::new();
    for object in raw.list(None).await.unwrap() {
        if !is_unit(&object.key) { continue; }
        let sealed = raw.get(&object.key).await.unwrap();
        if UnitHeader::parse(&object.key, &sealed).unwrap().key == keys.name(1) { units.push(object.key); }
    }
    assert!(!units.is_empty(), "the flush sealed units under the generation the rotation retires");

    let erasure_deadline = receipt.unreadable_by.0 + 60_000_000;
    let destroy_at = rtdb_index::fold_meta::destroy_by(Timestamp(erasure_deadline)).0;
    cell.at(destroy_at - 1);
    for unit in &units { node_b.get(unit).await.unwrap(); }
    assert!(cache.resident_bytes() > 0, "node B caches the plaintext and the unit key that opened it");

    cell.at(destroy_at);
    assert_eq!(node_a.reclaim_keys().await.unwrap().retired_generation, Some(1), "node A's forced destroy");
    assert!(keys.destroyed(1).await.unwrap());

    cell.at(erasure_deadline);
    for unit in &units {
        assert_eq!(Anomaly::from(node_b.get(unit).await.unwrap_err()).code, "rtdb/unit-erased", "{unit} by the erasure deadline");
    }
    assert_eq!(cache.resident_bytes(), 0, "node B keeps no plaintext of the destroyed generation");
}

const SIBLING: Uuid = Uuid::from_u128(0x623456789abcdef0123456789abcdef0);

/// A parent whose writer runs at an epoch of at least `parent_epoch`, that wrote row 1 and forked `CHILD`, and `SIBLING`
/// too where asked, both woken once with registered roots; then the parent is dropped, and the child erases row 1 and drains. Returns the cell, the child, the
/// sibling, the objects sealed under the parent's generation 1 before the erase, and the destroy time of the child's
/// erase.
async fn erased_after_the_parent_ended(sibling: bool, parent_epoch: u64)
    -> (Cell, MultiDatabase, Option<MultiDatabase>, Vec<rtdb_store::ObjectKey>, i64)
{
    use rtdb_storage::sealing::unit::UnitHeader;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    while parent.authority().unwrap().epoch.0 < parent_epoch {
        parent = cell.writer(DATABASE, 1).await;
    }
    parent.transact(&put(1, 1, "inherited")).await.unwrap();
    if parent_epoch > 1 {
        let parent_epoch = parent.authority().unwrap().epoch.0;
        // Its own destroys install the parent's epoch on its key domain in the domain ledger, as a long-lived parent's do.
        let crate::domain::Ledgers::Holder(ledgers) = parent.options.ledgers.as_ref() else { panic!("the parent holds") };
        let sign = |message: &[u8]| crate::domain::sign_grant(ledgers.signer.as_ref(), message);
        let earlier = rtdb_types::kernel::KeyName { domain: crate::head::incarnation(DATABASE), generation: 99 };
        ledgers.domain.condemn(parent_epoch, crate::head::incarnation(DATABASE), earlier, Timestamp(10), &sign).await.unwrap();
    }
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.retained_root(None).await.unwrap();
    let sibling = if sibling {
        parent.fork(rtdb_lineage::Inc(SIBLING), at).await.unwrap();
        cell.child_for(SIBLING, DATABASE, at, root).await;
        let mut sibling = cell.writer(SIBLING, 1).await;
        sibling.retained_root(None).await.unwrap();
        Some(sibling)
    } else {
        None
    };
    let raw: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let parents_generation = rtdb_types::kernel::KeyName { domain: crate::head::incarnation(DATABASE), generation: 1 };
    let mut copies = Vec::new();
    for object in raw.list(Some(&rtdb_store::ObjectKey::new("~objects").unwrap())).await.unwrap() {
        let sealed = raw.get(&object.key).await.unwrap();
        if UnitHeader::parse(&object.key, &sealed).unwrap().key == parents_generation { copies.push(object.key); }
    }
    assert!(!copies.is_empty(), "the parent published row 1 under its own generation");
    drop(parent);
    cell.storage.dispose(DATABASE).await.unwrap();

    let erased = child.transact(&erase(2, 1)).await.unwrap();
    child.finish_key_rotation().await.unwrap();
    drain(&cell, CHILD, &mut child, 10).await;
    let erase_by = child.erasure_deadline(rtdb_types::kernel::Pos(erased.basis.position())).unwrap();
    (cell, child, sibling, copies, rtdb_index::fold_meta::destroy_by(erase_by).0)
}

fn parents_generation() -> rtdb_types::kernel::KeyName {
    rtdb_types::kernel::KeyName { domain: crate::head::incarnation(DATABASE), generation: 1 }
}

#[tokio::test]
async fn an_ended_parents_copies_of_a_childs_erased_rows_go_by_the_erasure_deadline() {
    use crate::ObligationReason;
    let (cell, mut child, _, copies, destroy_at) = erased_after_the_parent_ended(false, 1).await;
    assert!(child.obligations().await.unwrap().obligations.iter()
        .any(|obligation| obligation.reason == ObligationReason::ErasureDeadline && obligation.at.0 == destroy_at),
        "the child owes the copies at the destroy time");

    cell.at(destroy_at - 1);
    child.reclaim_keys().await.unwrap();
    for key in &copies { assert!(cell.store.head(key).await.is_ok(), "{key} stays until the destroy time"); }
    cell.at(destroy_at);
    child.reclaim_keys().await.unwrap();
    for key in &copies { assert!(cell.store.head(key).await.is_err(), "{key} is deleted at the destroy time"); }
    assert!(child.stream.keys.service().destroyed(parents_generation()).await.unwrap(),
        "nothing live needs the ended parent's generation any more");
    assert!(cell.forced.retained().is_empty());
}

#[tokio::test]
async fn a_live_sibling_that_still_reaches_an_ended_parents_copy_keeps_it_and_is_named_in_an_incident() {
    let (cell, mut child, sibling, copies, destroy_at) = erased_after_the_parent_ended(true, 1).await;
    let _sibling = sibling.expect("the sibling");
    cell.at(destroy_at);
    child.reclaim_keys().await.unwrap();
    for key in &copies { assert!(cell.store.head(key).await.is_ok(), "{key} is the sibling's to erase"); }
    assert!(!child.stream.keys.service().destroyed(parents_generation()).await.unwrap());
    let retained = cell.forced.retained();
    assert!(!retained.is_empty() && retained.iter()
        .all(|(eraser, _, holder, retention)| (*eraser, *holder, *retention) == (CHILD, SIBLING, crate::CopyRetention::Expected)),
        "each kept copy names the live sibling, which holds its own copy as the erase scope expects: {retained:?}");
    let reported = retained.len();
    child.reclaim_keys().await.unwrap();
    assert_eq!(cell.forced.retained().len(), reported, "the same holders are reported once");
}

#[tokio::test]
async fn a_declared_loss_root_requires_its_exact_successor_record() {
    use crate::{ColdRoot, ForkCut, ForkRoot};

    let cell = Cell::new();
    let fork = ForkRoot { parent: DATABASE, at: 7, root: [1; 32], cut: ForkCut::Head, depth: 1, window: crate::DEFAULT_HISTORY_WINDOW };
    let ordinary = ColdRoot::Fork(fork);
    let loss = ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss, ..fork });
    assert!(cell.storage.admits_cold_root(CHILD, &ordinary).await.unwrap());
    assert!(!cell.storage.admits_cold_root(CHILD, &loss).await.unwrap());

    cell.storage.declare_lost(DATABASE, CHILD).await.unwrap();
    assert!(cell.storage.admits_cold_root(CHILD, &loss).await.unwrap());
    assert!(!cell.storage.admits_cold_root(SIBLING, &loss).await.unwrap());
}

#[tokio::test]
async fn an_erase_in_a_lost_databases_successor_reaches_the_forks_taken_before_the_loss() {
    let (cell, mut child, sibling, copies, destroy_at) = erased_after_the_parent_ended(true, 1).await;
    let mut sibling = sibling.expect("the sibling");
    cell.storage.declare_lost(DATABASE, CHILD).await.unwrap();
    cell.storage.declare_lost(DATABASE, CHILD).await.unwrap();
    assert!(cell.storage.declare_lost(DATABASE, SIBLING).await.is_err(), "a lost database has one successor");
    assert_eq!(visible_docs(&sibling).await, 1, "the sibling reads the row it forked with");
    sibling.reclaim_keys().await.unwrap();
    assert_eq!(visible_docs(&sibling).await, 0, "the successor's erase reaches the fork taken before the loss");
    drain(&cell, SIBLING, &mut sibling, 20).await;
    cell.at(destroy_at);
    child.reclaim_keys().await.unwrap();
    for key in &copies { assert!(cell.store.head(key).await.is_err(), "{key} goes by the successor's erasure deadline"); }
    assert!(cell.forced.retained().is_empty(), "the sibling is in the successor's family, so no copy is held outside it");
}

#[tokio::test]
async fn an_ended_parents_generation_is_destroyed_by_a_child_at_a_lower_epoch_than_the_parent_ran_at() {
    let (cell, mut child, _, copies, destroy_at) = erased_after_the_parent_ended(false, 5).await;
    cell.at(destroy_at);
    child.reclaim_keys().await.unwrap();
    for key in &copies { assert!(cell.store.head(key).await.is_err(), "{key} is deleted at the destroy time"); }
    assert!(child.stream.keys.service().destroyed(parents_generation()).await.unwrap(),
        "the child's lower epoch condemns the generation of a parent that last ran at epoch 5");
    assert_eq!(crate::domain::copies_owed(cell.store.as_ref(), CHILD).await.unwrap(), None, "nothing about the copies stays owed");
}

#[tokio::test]
async fn concurrent_copy_erasers_never_delete_a_reachable_copy_and_count_each_deletion_once() {
    let (cell, _child, sibling, copies, destroy_at) = erased_after_the_parent_ended(true, 1).await;
    drop(sibling);
    cell.at(destroy_at);
    let (first, second) = tokio::join!(cell.storage.erase_condemned(None), cell.storage.erase_condemned(None));
    assert_eq!(first.unwrap() + second.unwrap(), 0, "the live sibling reaches every copy");
    for key in &copies { assert!(cell.store.head(key).await.is_ok()); }

    cell.storage.dispose(SIBLING).await.unwrap();
    let (first, second) = tokio::join!(cell.storage.erase_condemned(None), cell.storage.erase_condemned(None));
    assert_eq!(first.unwrap() + second.unwrap(), copies.len(), "each copy's deletion is recorded by one pass");
    for key in &copies { assert!(cell.store.head(key).await.is_err()); }
    assert_eq!(cell.storage.erase_condemned(None).await.unwrap(), 0, "a later pass finds nothing left");
}

/// A parent that erased a row its fork child inherited, the child, and the legal deadline of the parent's erase.
async fn erased_with_a_legal_deadline() -> (Cell, MultiDatabase, MultiDatabase, Timestamp, (u64, [u8; 32])) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "erased")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(2, 2, "child")).await.unwrap();
    let child_root = child.retained_root(None).await.unwrap();
    let erased = parent.transact(&erase(3, 1)).await.unwrap().basis.position();
    let erase_by = legal_deadline(&parent, erased);
    (cell, parent, child, erase_by, child_root)
}

#[tokio::test]
async fn a_child_that_applies_a_notice_late_keeps_its_ancestors_legal_deadline() {
    use crate::ObligationReason;
    let (cell, _parent, mut child, erase_by, _) = erased_with_a_legal_deadline().await;
    let destroy_at = rtdb_index::fold_meta::destroy_by(erase_by).0;
    cell.at(destroy_at - 1_000_000);
    child.reclaim_keys().await.unwrap();
    let erasure = owed(&child.obligations().await.unwrap().obligations, ObligationReason::ErasureDeadline).expect("the applied erase is owed");
    assert_eq!(erasure, destroy_at, "δ_e is the ancestor's legal deadline, not the apply time plus the child's own δ_e");
    let parked = child.park().await.unwrap();
    assert_eq!(owed(&parked.obligations.obligations, ObligationReason::ErasureDeadline), Some(destroy_at));
}

#[tokio::test]
async fn a_grandchild_inherits_the_ancestors_legal_deadline_through_its_parents_notice() {
    use crate::ObligationReason;
    const GRANDCHILD: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    let (cell, _parent, mut child, erase_by, _) = erased_with_a_legal_deadline().await;
    let (child_at, child_root) = child.retained_root(None).await.unwrap();
    child.fork(rtdb_lineage::Inc(GRANDCHILD), child_at).await.unwrap();
    cell.child_for(GRANDCHILD, CHILD, child_at, child_root).await;
    let mut grandchild = cell.writer(GRANDCHILD, 1).await;

    let destroy_at = rtdb_index::fold_meta::destroy_by(erase_by).0;
    cell.at(destroy_at - 2_000_000);
    child.reclaim_keys().await.unwrap();
    cell.at(destroy_at - 1_000_000);
    grandchild.reclaim_keys().await.unwrap();
    assert!(applied(&grandchild, CHILD) > child_at, "the grandchild applied its parent's notice");
    assert_eq!(owed(&grandchild.obligations().await.unwrap().obligations, ObligationReason::ErasureDeadline), Some(destroy_at),
        "the child's notice carries the original deadline on");
}

#[tokio::test]
async fn a_revoked_custody_groups_key_is_owed_at_its_legal_deadline_when_the_database_parks() {
    use crate::ObligationReason;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await.with_row_custody().unwrap();
    let group = [5; 16];
    writer.token_authority().custody_vault().create(group).await.unwrap();
    writer.transact(&request(5, Op::CreateCustodyGroup { group })).await.unwrap();
    let inventory_sha256 = writer.head().meta.custody_inventory(group).unwrap().sha256;
    let revoked = writer.transact(&request(6, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
    let bound = i64::try_from(rtdb_index::fold_meta::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
    let parked = writer.park().await.unwrap();
    let destroy_at = rtdb_index::fold_meta::destroy_by(Timestamp(revoked.system_time.0 + bound));
    assert_eq!(owed(&parked.obligations.obligations, ObligationReason::CustodyDestroy), Some(destroy_at.0));
}

#[test]
fn a_committed_head_agrees_with_the_journal_until_a_masking_record_passes_it() {
    let committed = 7;
    assert!(QuorumHead { head: 7, last_masking: 3 }.agrees_through(committed).unwrap());
    assert!(QuorumHead { head: 12, last_masking: 7 }.agrees_through(committed).unwrap(), "rows written past it");
    assert!(!QuorumHead { head: 12, last_masking: 8 }.agrees_through(committed).unwrap());
    let regressed = QuorumHead { head: 6, last_masking: 0 }.agrees_through(committed).unwrap_err();
    assert_eq!(regressed.code, "rtdb/journal-regressed");
}

#[tokio::test]
async fn a_fork_opens_its_edge_before_it_reads_a_root_through_its_cut_and_its_settlement_closes_the_edge() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "before the cut")).await.unwrap();
    parent.flush().await.unwrap();
    let cut = parent.head().cut().system_time;
    parent.transact(&put(2, 2, "after the cut")).await.unwrap();

    let point = parent.fork_root("copy", crate::ForkFrom::AsOf(cut)).await.unwrap();
    assert_eq!(point.cap, Some(cut));
    assert!(point.at >= parent.head().cut().basis.position(), "the root is cut through the head, past the fork's cut");
    let edges = crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap();
    assert_eq!(edges["copy"].roots, [(point.at, point.root)], "the edge records the root its fork read");
    assert_eq!(parent.fork_root("copy", crate::ForkFrom::AsOf(cut)).await.unwrap().root, point.root, "a repeat keeps the edge");

    let hold = super::fork::edge_hold_id("copy", point.at);
    assert!(parent.state().holds.contains(hold), "the log holds the root's announce while the edge is open");
    parent.close_fork_edge("copy").await.unwrap();
    assert!(crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap().is_empty());
    assert!(!parent.state().holds.contains(hold), "closing the edge releases the hold");
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_keeps_every_file_the_childs_root_names() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "before the pass")).await.unwrap();
    parent.flush().await.unwrap();
    parent.transact(&put(2, 2, "added while the pass runs")).await.unwrap();
    let (point, pass) = futures::join!(parent.fork_root("copy", crate::ForkFrom::Root(None)), cell.storage.collect_db(DATABASE));
    let point = point.unwrap();
    pass.unwrap();
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;

    assert_eq!(parent.fork(rtdb_lineage::Inc(CHILD), point.at).await.unwrap(), (point.at, point.root));
    cell.child(DATABASE, point.at, point.root).await;
    let mut child = cell.reader(CHILD).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the file written before the pass is still there");
    assert!(child.tx_status(&[2; 16]).await.is_ok(), "and so is the one the fork's root added after it");
}

#[tokio::test]
async fn a_collection_pass_racing_a_fork_with_its_edge_but_no_root_yet_deletes_nothing_that_root_names() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "before the edge")).await.unwrap();
    parent.flush().await.unwrap();
    let newest = parent.newest_retained_announce(None).map(|(_, through, root)| (through, root));
    assert!(newest.is_some());
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, "copy", 0, newest).await.unwrap();
    let pending = &crate::domain::fork_edges(cell.store.as_ref(), DATABASE).await.unwrap()["copy"];
    assert!(pending.roots.is_empty(), "the edge is pending");
    assert_eq!(pending.newest, newest, "and pins the parent's newest root by name");
    parent.transact(&put(2, 2, "added while the pass runs")).await.unwrap();
    let (point, pass) = futures::join!(parent.fork_root("copy", crate::ForkFrom::Root(None)), cell.storage.collect_db(DATABASE));
    let point = point.unwrap();
    pass.unwrap();
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;

    parent.fork(rtdb_lineage::Inc(CHILD), point.at).await.unwrap();
    cell.child(DATABASE, point.at, point.root).await;
    let mut child = cell.reader(CHILD).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok());
    assert!(child.tx_status(&[2; 16]).await.is_ok());
}

#[tokio::test]
async fn a_published_but_unrooted_file_survives_collection_until_a_root_covers_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "rooted")).await.unwrap();
    writer.flush().await.unwrap();
    let rooted = writer.head().cut().basis.position();
    let file = rtdb_store::ObjectKey::new(format!("~objects/{}/{:016x}", Uuid::from_u128(7).simple(), 1)).unwrap();
    // Uploaded under a tenure that has since ended, so only the unrooted publication keeps it.
    crate::domain::tags::tag(cell.store.as_ref(), DATABASE, 0, &file).await.unwrap();
    cell.store.put(&file, bytes::Bytes::from_static(b"published")).await.unwrap();
    crate::domain::record_unrooted(cell.store.as_ref(), DATABASE, rooted + 1, std::slice::from_ref(&file)).await.unwrap();

    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;
    assert!(cell.store.get_fresh(&file).await.is_ok(), "no root reaches the publication's position yet");

    writer.transact(&put(2, 2, "past the publication")).await.unwrap();
    writer.flush().await.unwrap();
    assert!(writer.head().cut().basis.position() > rooted);
    collect_all(&cell).await;
    cell.at(10 + 2 * 60_000_005);
    collect_all(&cell).await;
    assert!(cell.store.get_fresh(&file).await.is_err(), "a root past the position names it or proves nothing does");
}

#[tokio::test]
async fn a_pending_edge_pins_the_parents_newest_root_by_name_whatever_the_registry_says() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put(1, 1, "under the newest root")).await.unwrap();
    parent.flush().await.unwrap();
    let (at, root) = parent.newest_retained_announce(None).map(|(_, through, root)| (through, root)).unwrap();
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, "copy", 0, Some((at, root))).await.unwrap();
    crate::domain::forget_roots(cell.store.as_ref(), DATABASE).await.unwrap();
    collect_all(&cell).await;
    cell.at(10 + 60_000_005);
    collect_all(&cell).await;

    cell.child(DATABASE, at, root).await;
    let mut child = cell.reader(CHILD).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the edge alone kept the root's files");
}

#[tokio::test]
async fn a_databases_newest_root_object_is_current_whatever_its_registry_holds() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "rooted")).await.unwrap();
    writer.flush().await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    crate::domain::register_roots(cell.store.as_ref(), DATABASE, epoch, [], None, Vec::new()).await.unwrap();
    let files = current_files(&writer).await;
    assert!(!files.is_empty());
    // Tagged as though an ended tenure had uploaded them, so only a current root keeps them.
    for file in &files {
        crate::domain::tags::tag(cell.store.as_ref(), DATABASE, 0, file).await.unwrap();
    }

    collect_all(&cell).await;
    for file in &files {
        assert!(cell.store.get(file).await.is_ok(), "{file} the newest root object reaches stays");
    }
}

#[tokio::test]
async fn a_stale_newest_root_object_makes_collection_retire_less_never_more() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "older root")).await.unwrap();
    writer.flush().await.unwrap();
    writer.transact(&put(2, 2, "newer root")).await.unwrap();
    writer.flush().await.unwrap();
    let current = current_files(&writer).await;

    let newest = super::roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    cell.store.delete(&super::roots::root_key(DATABASE, newest.through).unwrap()).await.unwrap();
    let epoch = writer.authority().unwrap().epoch;
    crate::domain::register_roots(cell.store.as_ref(), DATABASE, epoch, [], None, Vec::new()).await.unwrap();
    assert!(super::roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().is_some_and(|root| root.through < newest.through));
    collect_all(&cell).await;

    for key in current {
        assert!(cell.store.get(&key).await.is_ok(), "{key} the current root reaches survives a pass whose newest root object is stale");
    }
    writer.transact(&put(3, 3, "after the pass")).await.unwrap();
}

/// One fixed secret per database, as a key home gives each lineage its own.
struct Lineages(std::collections::BTreeMap<Uuid, [u8; 32]>);

struct Secret([u8; 32]);

impl rtdb_types::LineageSecret for Secret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async move { Ok(self.0) })
    }
}

impl rtdb_types::LineageSecrets for Lineages {
    fn of(&self, database: [u8; 16]) -> Arc<dyn rtdb_types::LineageSecret> {
        Arc::new(Secret(self.0[&Uuid::from_bytes(database)]))
    }
}

/// Whether `database`'s live rows hold `id` of `table()` under the iid `secret` derives.
fn holds_under(database: &MultiDatabase, secret: [u8; 32], id: i64) -> bool {
    let iid = rtdb_types::LineageKeys::derive(&secret).unwrap().table(&table()).of(&EntityId::Integer(id));
    !database.head().live().point(&table(), iid, &rtdb_types::MemoryBudget::new(1 << 20)).unwrap().is_empty()
}

#[tokio::test]
async fn databases_of_two_lineages_store_the_same_id_under_different_iids() {
    const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages([(DATABASE, [1; 32]), (OTHER, [2; 32])].into())));
    let (log, other_log) = (cell.log(DATABASE).await, cell.log(OTHER).await);
    let mut one = cell.writer(DATABASE, &log, 1).await;
    let mut two = cell.writer(OTHER, &other_log, 1).await;
    one.transact(&put(1, 1, "one")).await.unwrap();
    two.transact(&put(1, 1, "two")).await.unwrap();
    assert!(holds_under(&one, [1; 32], 1) && !holds_under(&one, [2; 32], 1));
    assert!(holds_under(&two, [2; 32], 1) && !holds_under(&two, [1; 32], 1));
}

#[tokio::test]
async fn a_fork_child_writes_an_inherited_entity_under_its_parents_iid() {
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages([(DATABASE, [1; 32]), (CHILD, [1; 32])].into())));
    let log = cell.log(DATABASE).await;
    let mut parent = cell.writer(DATABASE, &log, 1).await;
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();

    let child_log = cell.child_log(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, &child_log, 1).await;
    child.transact(&put(2, 1, "the child's version")).await.unwrap();
    assert!(holds_under(&child, [1; 32], 1), "the child's version of the parent's entity has the parent's iid");
}

#[tokio::test]
async fn collection_keeps_every_catalog_page_of_registered_roots_of_two_lineages() {
    use futures::TryStreamExt as _;
    const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let secrets = [(DATABASE, [1; 32]), (OTHER, [2; 32])];
    let cell = Cell::with_lineage_secrets(Arc::new(Lineages(secrets.into())));
    let store: Arc<dyn rtdb_store::ObjectStore> = cell.store.clone();
    let mut reached = Vec::new();
    let mut tops = Vec::new();
    for (inc, secret) in secrets {
        cell.create(inc).await;
        let mut writer = cell.writer(inc, 1).await;
        writer.transact(&put(1, 1, "rooted")).await.unwrap();
        writer.flush().await.unwrap().expect("live rows are due");
        let announce = writer.state().announces.clone().unwrap().1.announce;
        let epoch = writer.authority().unwrap().epoch;
        crate::domain::register_roots(cell.store.as_ref(), inc, epoch, vec![(announce.through.0, announce.root, announce.keys.clone())], None, Vec::new())
            .await.unwrap();
        let root = rtdb_types::kernel::ObjectRef {
            name: rtdb_index::catalog::root_name(crate::head::incarnation(inc), rtdb_types::kernel::Pos(announce.through.0)),
            digest: announce.root,
        };
        let names = rtdb_types::ObjectNameKey::derive(&secret).unwrap();
        tops.push(rtdb_index::catalog::pages::root_key(&root, &names).unwrap());
        let pages: Vec<rtdb_store::ObjectKey> = rtdb_index::catalog::BoundedCatalog::reachable_pages(
            root, &store, names, rtdb_index::catalog::PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)),
        ).try_collect().await.unwrap();
        reached.extend(pages);
    }
    for (inc, _) in secrets {
        cell.storage.collect_db(inc).await.unwrap();
    }
    for key in tops.iter().chain(&reached) {
        assert!(cell.store.get(key).await.is_ok(), "{key}, which a registered root reaches under its own lineage, survives collection");
    }
}

mod seated;

/// `inc`'s root objects, oldest first, with the announced position and top digest each names.
async fn root_objects(cell: &Cell, inc: Uuid) -> Vec<(rtdb_store::ObjectKey, u64, [u8; 32])> {
    super::roots::root_objects(cell.store.as_ref(), inc).await.unwrap().into_iter().filter_map(|(key, root)| match root {
        super::roots::ColdRoot::Root(root) => Some((key, root.announce.through.0, root.announce.root)),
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
        announce_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;
    assert!(before.len() >= 5, "one root object per flush");
    let (_, at, root) = before[0].clone();
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, "copy", 0, Some((at, root))).await.unwrap();
    let (_, at, root) = before[1].clone();
    // An edge that pins no root of its own leads collection to the child, whose birth root names this one.
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, &CHILD.to_string(), 0, None).await.unwrap();
    cell.child(DATABASE, at, root).await;

    cell.storage.collect_db(DATABASE).await.unwrap();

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
        announce_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;

    cell.storage.collect_db(DATABASE).await.unwrap();

    assert_eq!(root_objects(&cell, DATABASE).await, before, "a restore anywhere above the default floor finds its root");
}

#[tokio::test]
async fn a_fork_child_born_on_an_old_root_keeps_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.transact(&put(1, 1, "under the old root")).await.unwrap();
    parent.flush().await.unwrap();
    let (old, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    crate::domain::open_edge(cell.store.as_ref(), DATABASE, &CHILD.to_string(), 0, None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    for key in 2..=6 {
        announce_root(&mut parent, key).await;
    }

    cell.storage.collect_db(DATABASE).await.unwrap();

    assert!(cell.store.get(&old).await.is_ok(), "the child's birth root names it");
    let mut child = cell.reader(CHILD).await;
    assert!(child.tx_status(&[1; 16]).await.is_ok(), "the child reads through the old root");
}

fn funded(key: u8) -> Transact {
    let mut request = put(key, i64::from(key), "funded");
    request.require.push(rtdb_tx::transact::DECISION_CLOCK_OFFER.into());
    request
}

#[tokio::test]
async fn a_funded_write_without_the_cells_limits_is_refused_as_unavailable() {
    use rtdb_tx::transact::FundingCommand;
    let cell = unlimited();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(!writer.supports_funded_transact() && !writer.supports_timed_store_append());
    let predecessor = writer.transact(&put(1, 1, "predecessor")).await.unwrap().basis;
    let head = writer.state().head;

    let book = FundingCommand::Book { predecessor, booking: [7; 16] };
    let refused = writer.transact_funded_serial(&funded(2), None, [3; 32], book, None).await.unwrap_err();
    assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unavailable, crate::journal::CELL_LIMITS_UNSET));
    assert_eq!(writer.state().head, head, "nothing was appended without caps");
}

#[tokio::test]
async fn a_key_rotation_without_the_cells_limits_is_refused_as_unavailable() {
    let cell = unlimited();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    let refused = writer.rotate_keys().await.unwrap_err();
    assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unavailable, crate::journal::CELL_LIMITS_UNSET));
    assert_eq!(writer.state().generation, 1, "the old generation still seals new writes");
}

const OTHER: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

/// Every object under `db`'s own prefixes.
async fn own_objects(cell: &Cell, db: Uuid) -> std::collections::BTreeSet<rtdb_store::ObjectKey> {
    let incarnation: String = crate::head::incarnation(db).0.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut objects = std::collections::BTreeSet::new();
    for prefix in [format!("catalog/{incarnation}"), format!("db/{db}"), format!("roots/{}", db.simple()),
        format!("tags/{}", db.simple()), format!("collection/retired/{}", db.simple()), format!("lineage/{}", db.simple())]
    {
        objects.extend(cell.store.list(Some(&rtdb_store::ObjectKey::new(prefix).unwrap())).await.unwrap().into_iter().map(|object| object.key));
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
            announce_root(&mut writer, key).await;
        }
        files.insert(db, current_files(&writer).await);
    }
    let other = own_objects(&cell, OTHER).await;

    assert!(cell.storage.collect_db(DATABASE).await.unwrap().deleted > 0, "the database that cut roots collects its own");
    assert_eq!(root_objects(&cell, DATABASE).await.len(), 2, "the newest announced root and the one before it");
    assert_eq!(own_objects(&cell, OTHER).await, other, "no other database's objects are retired");
    for file in &files[&OTHER] {
        assert!(cell.store.get(file).await.is_ok(), "{file} of the other database stays");
    }
}

#[tokio::test]
async fn each_root_cut_records_what_it_retires_until_a_pass_carries_it_out() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3 {
        announce_root(&mut writer, key).await;
    }
    let pending = |audit: crate::Audit| audit.retirements.get(&DATABASE).copied().unwrap_or(0);
    let before = pending(cell.storage.audit().await.unwrap());
    assert!(before >= 2, "a record per root cut");
    cell.storage.collect_db(DATABASE).await.unwrap();
    let after = pending(cell.storage.audit().await.unwrap());
    assert!(after < before, "a pass deletes the records it carried out");
    assert!(after >= 1, "the newest root's record waits while the root before it is current");
}

#[tokio::test]
async fn a_pass_over_one_database_reads_none_of_the_idle_ones() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=3 {
        announce_root(&mut writer, key).await;
    }
    // State a domain-wide pass would read and refuse: a malformed record and root object for each idle database.
    for n in 0..32u128 {
        let idle = Uuid::from_u128(0x9000 + n);
        let record = rtdb_store::ObjectKey::new(format!("collection/retired/{}/{:020}-00", idle.simple(), 1)).unwrap();
        cell.store.put(&record, bytes::Bytes::from_static(b"not a record")).await.unwrap();
        let root = super::roots::root_key(idle, Lsn(1)).unwrap();
        cell.store.put(&root, bytes::Bytes::from_static(b"not a root")).await.unwrap();
    }

    cell.storage.collect_db(DATABASE).await.expect("the pass reads only its own database's lineage");
    let audit = cell.storage.audit().await.unwrap();
    assert!(audit.retirements.len() >= 32, "the audit only counts, and so reads none of them either");
    assert!(audit.strays.is_empty() && audit.unreadable.len() >= 32, "an audit that cannot read a database names no stray");
    assert!(cell.storage.collect_db(Uuid::from_u128(0x9000)).await.is_err(), "while a pass over an idle database reads its own");
}

#[tokio::test]
async fn the_audit_names_an_object_nothing_accounts_for_as_a_stray_and_deletes_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=2 {
        announce_root(&mut writer, key).await;
    }
    let stray = rtdb_store::ObjectKey::new(format!("~objects/{}/stray", Uuid::from_u128(0xdead).simple())).unwrap();
    cell.store.put(&stray, bytes::Bytes::from_static(b"untagged")).await.unwrap();
    let tagged = rtdb_store::ObjectKey::new(format!("~objects/{}/tagged", Uuid::from_u128(0xdead).simple())).unwrap();
    crate::domain::tags::tag(cell.store.as_ref(), DATABASE, 1, &tagged).await.unwrap();
    cell.store.put(&tagged, bytes::Bytes::from_static(b"tagged")).await.unwrap();

    let audit = cell.storage.audit().await.unwrap();
    assert!(audit.unreadable.is_empty());
    assert_eq!(audit.strays, vec![stray.clone()], "only the untagged object no root reaches is a stray");
    assert!(cell.store.get(&stray).await.is_ok(), "the audit deletes nothing");
}

#[tokio::test]
async fn a_fork_past_the_fanout_is_refused_and_leaves_the_child_unrecorded() {
    let cell = Cell::new();
    let store = cell.store.as_ref();
    for n in 0..crate::domain::MAX_FORK_FANOUT as u128 {
        crate::domain::record_child(store, DATABASE, Uuid::from_u128(0x1_0000 + n)).await.unwrap();
    }
    let extra = Uuid::from_u128(0x2_0000);
    assert!(crate::domain::record_child(store, DATABASE, extra).await.is_err());
    crate::domain::record_child(store, SIBLING, extra).await.expect("the refused child was left with no parent");
    crate::domain::record_child(store, DATABASE, Uuid::from_u128(0x1_0000)).await
        .expect("a recorded child's retry is not a new child");
}

#[tokio::test]
async fn a_pin_release_retires_the_root_that_pin_protected() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.set_history_window(Duration::from_micros(1)).await.unwrap();
    parent.transact(&put(1, 1, "shared")).await.unwrap();
    parent.flush().await.unwrap();
    let (pinned, at, root) = root_objects(&cell, DATABASE).await.into_iter().next_back().unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;
    child.transact(&put(3, 3, "child only")).await.unwrap();
    child.park().await.unwrap();
    for key in 2..=5 {
        announce_root(&mut parent, key).await;
    }
    parent.collect().await.unwrap();
    assert!(cell.store.get(&pinned).await.is_ok(), "the child's fork pin keeps the root it was born on");

    parent.reclaim_keys().await.unwrap();

    assert!(parent.state().transactions.head().meta.fork_pin(CHILD.as_bytes()).is_none());
    assert!(cell.store.get(&pinned).await.is_err(), "the release retires the root the pin protected");
}

const LIMITS: rtdb_stream_journal::log::LogLimits = rtdb_stream_journal::log::LogLimits {
    quiet_ms: 100, quota_bytes: 64 << 20, max_record_bytes: 1 << 20, journal: rtdb_stream_journal::JournalId(1),
};

/// A cell whose head register names no cell limits.
fn unlimited() -> Cell {
    let cell = Cell::new();
    cell.logs.log().set_limits(None);
    cell
}

/// The offer a booking issues runs from the signed reading 2s to its cutoff 3s.
const OFFER_CUTOFF: i64 = 3_000_000;
const IN_OFFER: (i64, i64) = (2_100_000, 2_100_010);

/// A booking of `funded(2)` against a fresh predecessor, at signed and witnessed time 1s.
async fn booked(cell: &Cell, writer: &mut MultiDatabase) -> rtdb_tx::transact::FundingCommand {
    use rtdb_tx::transact::FundingCommand;
    let predecessor = writer.transact(&put(1, 1, "predecessor")).await.unwrap().basis;
    cell.at(1_000_000);
    cell.stamps.sign(&[(1_000_000, 1_000_010)]);
    cell.logs.log().set_time(1_000_010);
    let booking = writer.transact_funded_serial(&funded(2), None, [3; 32], FundingCommand::Book { predecessor, booking: [7; 16] }, None)
        .await.unwrap();
    assert!(matches!(booking.outcome, rtdb_tx::transact::Outcome::Then), "{booking:?}");
    assert!(booking.decision_clock.is_some_and(|offer| offer.before() == Timestamp(OFFER_CUTOFF)));
    cell.at(IN_OFFER.0);
    FundingCommand::Consume { booking: [7; 16] }
}

#[tokio::test]
async fn a_funded_booking_settles_when_witnessed_time_places_it_within_the_cutoff() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    assert!(writer.supports_funded_transact() && writer.supports_funded_appointment());
    let consume = booked(&cell, &mut writer).await;

    cell.stamps.sign(&[IN_OFFER]);
    cell.logs.log().set_time(IN_OFFER.1);
    let head = writer.state().head;
    let receipt = writer.transact_funded_serial(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert!(matches!(receipt.outcome, rtdb_tx::transact::Outcome::Then), "{receipt:?}");
    assert_eq!(writer.state().head, Lsn(head.0 + 2), "the original and its terminal");
    assert_eq!(writer.tx_status(&[2; 16]).await.unwrap().basis, receipt.basis, "the receipt publishes at the terminal");
}

#[tokio::test]
async fn a_funded_original_durable_too_late_is_refused_and_not_booked() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let consume = booked(&cell, &mut writer).await;

    // Observed and admitted in time; the keepers witness the original's own append at the cutoff.
    cell.stamps.sign(&[IN_OFFER]);
    cell.logs.log().set_time(OFFER_CUTOFF);
    let receipt = writer.transact_funded_serial(&funded(2), None, [3; 32], consume, None).await.unwrap();
    let rtdb_tx::transact::Outcome::Refused { error } = &receipt.outcome else { panic!("{receipt:?}") };
    assert_eq!(error.code, rtdb_tx::transact::LATE_DURABILITY);

    let again = writer.transact_funded_serial(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert_eq!(again.basis, receipt.basis, "the refused booking replays its refusal rather than booking again");
}

#[tokio::test]
async fn a_funded_original_left_pending_by_a_crash_is_refused_by_the_next_term() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let consume = booked(&cell, &mut writer).await;

    cell.stamps.sign(&[IN_OFFER]);
    cell.logs.log().set_time(IN_OFFER.1);
    let ordered = writer.order_funded(&funded(2), None, [3; 32], consume, None).await.unwrap();
    assert!(matches!(ordered, super::funded::Ordered::Pending(_)), "a consumption waits for its terminal");
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    let receipt = successor.tx_status(&[2; 16]).await.unwrap();
    let rtdb_tx::transact::Outcome::Refused { error } = &receipt.outcome else { panic!("{receipt:?}") };
    assert_eq!(error.code, rtdb_tx::transact::LATE_DURABILITY);
}

fn adapter_erase(key: u8, reach: crate::EraseReach) -> crate::EraseRows {
    crate::EraseRows {
        table: table(),
        key: vec![key; 16],
        permit_digest: [7; 32],
        selector: crate::EraseSelector::Keys(vec![b"subject".to_vec()]),
        reach,
    }
}

fn erasable(key: u8) -> Transact {
    request(key, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Erasable })
}

fn put_binary_subject(key: u8) -> Transact {
    let mut transact = put(key, 1, "kept");
    let Op::Put { rows, .. } = &mut transact.ops[0] else { unreachable!() };
    rows[0].id = EntityId::Binary(b"subject".to_vec());
    transact
}

#[tokio::test]
async fn an_adapter_erase_names_only_an_erasable_table_and_its_retry_returns_the_original_cut_and_deadline() {
    use crate::EraseReach::IssuerAndDescendants;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let unknown = writer.erase_rows(adapter_erase(9, IssuerAndDescendants)).await.unwrap_err();
    assert_eq!(unknown.code, rtdb_types::UNKNOWN_TABLE);

    writer.transact(&put_binary_subject(1)).await.unwrap();
    let refused = writer.erase_rows(adapter_erase(9, IssuerAndDescendants)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_types::NOT_ERASABLE, "a table that never declared itself erasable refuses the erase");

    writer.transact(&erasable(2)).await.unwrap();
    let first = writer.erase_rows(adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    writer.transact(&put(3, 3, "after")).await.unwrap();
    let retried = writer.erase_rows(adapter_erase(9, IssuerAndDescendants)).await.unwrap();
    assert_eq!(retried, first, "an identical retry returns the original cut and erase_by");
    assert!(first.erase_by >= first.system_time);
}

#[tokio::test]
async fn a_family_erase_is_forbidden_below_the_lineage_root_and_unsupported_at_it() {
    use crate::EraseReach::Family;
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    parent.transact(&put_binary_subject(1)).await.unwrap();
    parent.transact(&erasable(2)).await.unwrap();
    parent.flush().await.unwrap().expect("live rows are due");
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork(rtdb_lineage::Inc(CHILD), at).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let mut child = cell.writer(CHILD, 1).await;

    let forbidden = child.erase_rows(adapter_erase(9, Family)).await.unwrap_err();
    assert_eq!((forbidden.category, forbidden.code.as_str()), (AnomalyCategory::Forbidden, rtdb_types::ERASE_FAMILY_FORBIDDEN));
    let unsupported = parent.erase_rows(adapter_erase(9, Family)).await.unwrap_err();
    assert_eq!(unsupported.category, AnomalyCategory::Unsupported);
    assert_eq!(unsupported.context.get("feature").and_then(|feature| feature.as_str()), Some("erase.family"));
}

#[tokio::test]
async fn the_writer_trims_once_its_oldest_held_epoch_falls_before_today() {
    let day = rtdb_stream_journal::log::DAY_MICROS;
    let cell = Cell::new();
    cell.at(3 * day - 1_000_000);
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put(1, 1, "before midnight")).await.unwrap();
    assert_eq!(writer.stream.oldest_epoch_held(), Some(2));

    cell.at(3 * day + 1_000_000);
    writer.flush().await.unwrap();
    assert!(writer.stream.oldest_epoch_held().is_none_or(|held| held >= 3),
        "two seconds after midnight, far inside the fixed cadence, the writer has trimmed every record of the old day");
    assert_eq!(visible_docs(&writer).await, 1, "what it trimmed is in its roots");
}

#[tokio::test]
async fn an_adapter_erase_while_a_key_retirement_is_pending_is_overloaded_on_erase() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.transact(&put_binary_subject(1)).await.unwrap();
    writer.transact(&erasable(2)).await.unwrap();
    writer.rotate_keys().await.unwrap();
    let error = writer.erase_rows(adapter_erase(9, crate::EraseReach::IssuerAndDescendants)).await.unwrap_err();
    assert_eq!((error.category, error.code.as_str()), (AnomalyCategory::Busy, rtdb_types::OverloadCause::Erase.code()),
        "the retiring generation has not been destroyed, so the erase admission is full");
}

#[tokio::test]
async fn a_feed_hold_pins_the_cursors_batch_and_is_recorded_after_it() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(&put(1, 1, "held")).await.unwrap();
    let after = first.basis.position();
    let recorded = writer.hold_feed("feed", after, longest(first.system_time)).await.unwrap();
    assert!(recorded.basis.position() > after, "the hold is recorded after its cursor");
    assert_eq!(writer.head().meta.pin("feed").map(|pin| pin.time), Some(first.system_time));
    let beyond = writer.hold_feed("late", after, Timestamp(longest(first.system_time).0 + 1)).await.unwrap_err();
    assert_eq!(beyond.code, rtdb_types::PIN_OUT_OF_WINDOW);
}

#[tokio::test]
async fn a_repeated_feed_hold_returns_its_original_cut_and_another_cursor_under_its_id_conflicts() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(&put(1, 1, "held")).await.unwrap();
    let recorded = writer.hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap();
    let second = writer.transact(&put(2, 2, "later")).await.unwrap();
    let repeated = writer.hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap();
    assert_eq!(repeated, recorded, "a retry answers with the cut of the hold's own record");
    assert_eq!(writer.head().cut().basis.position(), second.basis.position(), "a retry appends nothing");
    let moved = writer.hold_feed("feed", second.basis.position(), longest(second.system_time)).await.unwrap_err();
    assert_eq!(moved.code, rtdb_types::PIN_CONFLICT);
    assert_eq!(moved.category, rtdb_types::AnomalyCategory::Incorrect);
    drop(writer);

    let mut reopened = cell.writer(DATABASE, 2).await;
    assert_eq!(
        reopened.hold_feed("feed", first.basis.position(), longest(first.system_time)).await.unwrap(), recorded,
        "replay folds the record's position into the pin",
    );
}
