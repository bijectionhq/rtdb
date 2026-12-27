use std::collections::VecDeque;

use super::*;
use crate::due_kind::FAILING_AFTER;
use crate::due_queue::RefusedDatabases;
use rtdb_attachment::timer::EventTimer;
use rtdb_value::{coord::Lsn, id::TableRef};

struct MockExecutor {
    head: Mutex<HeadFireState>,
    move_fenced: Mutex<bool>,
    /// Whether the head that says where a database is cannot be read.
    unplaced: Mutex<bool>,
    /// The pool that holds the head, where that is not the runner's.
    elsewhere: Mutex<Option<Pool>>,
    row_fires: Mutex<Vec<rtdb_attachment::timer::TimerId>>,
    purposes: Mutex<Vec<Db>>,
    fired: Mutex<Vec<DuePurpose>>,
    disposals: Mutex<Vec<DueMarker>>,
    disposal: Mutex<Disposal>,
    outcome: Mutex<FireOutcome>,
    gate: Semaphore,
    peer: Option<tokio::sync::mpsc::Sender<Db>>,
}

impl Default for MockExecutor {
    fn default() -> Self {
        Self {
            head: Mutex::new(HeadFireState::default()),
            move_fenced: Mutex::new(false),
            unplaced: Mutex::new(false),
            elsewhere: Mutex::new(None),
            row_fires: Mutex::new(Vec::new()),
            purposes: Mutex::new(Vec::new()),
            fired: Mutex::new(Vec::new()),
            disposals: Mutex::new(Vec::new()),
            disposal: Mutex::new(Disposal::Disposed),
            outcome: Mutex::new(FireOutcome::Done),
            gate: Semaphore::new(1),
            peer: None,
        }
    }
}

struct Owner(Mutex<bool>);

impl ShardOwnership for Owner {
    fn owns(&self, _rank_key: &str, _now: Millis) -> bool { *self.0.lock() }
}

fn runner_with(exec: Arc<MockExecutor>, config: DueRunnerConfig, owner: Arc<Owner>) -> (DueStore, DueRunner) {
    let registers = DueStore::in_memory();
    let runner = DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: Pool::new("p"),
        node: NodeId::new("n"),
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::system::wall(),
        config,
        registers: registers.clone(),
        executor: exec,
        ownership: owner,
        claims: Arc::default(),
    });
    (registers, runner)
}

fn runner(exec: Arc<MockExecutor>) -> (DueStore, DueRunner) {
    runner_with(exec, DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(), Arc::new(Owner(Mutex::new(true))))
}

impl Default for HeadFireState {
    fn default() -> Self { Self::Cold }
}

#[async_trait]
impl DueExecutor for MockExecutor {
    async fn due_place(&self, _db: Db) -> Result<DuePlace> {
        if *self.unplaced.lock() { return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The head is unread")); }
        if let Some(pool) = self.elsewhere.lock().clone() { return Ok(DuePlace::Elsewhere(pool)); }
        Ok(if *self.move_fenced.lock() { DuePlace::Held } else { DuePlace::Here })
    }
    async fn head_state(&self, _db: Db) -> Result<HeadFireState> { Ok(*self.head.lock()) }
    async fn confirmed_time(&self) -> Result<rtdb_value::timestamp::Timestamp> { Ok(rtdb_value::timestamp::Timestamp(7_200_000_000)) }
    async fn maintain(&self, db: Db, _work: &MaintenanceWork) -> Result<FireOutcome> {
        self.purposes.lock().push(db);
        if let Some(peer) = &self.peer {
            peer.send(db).await.unwrap();
            std::future::pending::<()>().await;
        }
        Ok(self.outcome.lock().clone())
    }
    async fn fire_row_deadline(&self, _db: Db, timer: &EventTimer) -> Result<()> {
        self.row_fires.lock().push(timer.id);
        Ok(())
    }
    async fn settle_restore(&self, db: Db, due_since: Millis) -> Result<FireOutcome> {
        assert_eq!(due_since, 0, "a wait after a failure does not make the restore younger");
        self.purposes.lock().push(db);
        Ok(self.outcome.lock().clone())
    }
    async fn run_purpose(&self, db: Db, purpose: &DuePurpose) -> Result<FireOutcome> {
        self.purposes.lock().push(db);
        self.fired.lock().push(purpose.clone());
        drop(self.gate.acquire().await.expect("gate open"));
        Ok(self.outcome.lock().clone())
    }
    async fn dispose_registers(&self, marker: &DueMarker) -> Result<Disposal> {
        self.disposals.lock().push(marker.clone());
        Ok(*self.disposal.lock())
    }
}

fn hold_timer(at_micros: i64, id: u128) -> EventTimer {
    EventTimer {
        target: rtdb_attachment::timer::DueTarget::Unsharded, id: rtdb_attachment::timer::TimerId::of_test(id),
        table: TableRef::new("public", "seats"), role: "hold".into(), at_micros,
    }
}

#[tokio::test]
async fn a_claimed_fire_reads_its_payload_from_the_claim_and_disposes_the_armed_invitation() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let timers = registers.timers();
    let db = Db(Uuid::from_u128(79));
    let row = hold_timer(0, 80);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
        .find(|work| work.marker == marker).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    assert_eq!(*exec.row_fires.lock(), vec![row.id], "the row deadline fired from the payload its claim carries");
    assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());

    let disposed = Db(Uuid::from_u128(81));
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, disposed);
    timers.arm_in_pool(&disposal, "n", None).await.unwrap();
    let work = timers.due(&pool, &disposal.prefix(), 0, 8).await.unwrap().into_iter()
        .find(|work| work.marker == disposal).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    let asked = exec.disposals.lock().clone();
    assert_eq!(asked.len(), 1);
    assert_eq!((asked[0].kind, asked[0].db()), (DueKind::RegisterDisposal, Some(disposed)));
    assert!(asked[0].at > 0, "disposal names the claim's successor, not the retired invitation");
    assert!(timers.markers_of(&pool, &disposed.to_string()).await.unwrap().is_empty());
}

/// A renewal during a slow read moves the claimed key, and a deadline that then settled would never fire.
#[tokio::test]
async fn a_deadline_whose_claim_was_renewed_before_its_payload_was_read_is_not_discharged() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (pool, db, timers) = (Pool::new("p"), Db(Uuid::from_u128(79)), registers.timers());
    let row = hold_timer(0, 80);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter().find(|work| work.marker == marker).unwrap();
    let claim = timers.retime(&work, 0, 100, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap().work;
    let renewed = timers.retime(&claim, 0, 200, Attempt::Renew).await.unwrap().unwrap().work;

    assert_eq!(runner.fire_marker(&marker, &claim.marker).await.unwrap(), FireOutcome::NotYet);
    assert!(exec.row_fires.lock().is_empty());
    assert_eq!(runner.fire_marker(&marker, &renewed.marker).await.unwrap(), FireOutcome::Done);
    assert_eq!(*exec.row_fires.lock(), [row.id]);
}

#[tokio::test]
async fn a_due_of_a_database_whose_head_cannot_be_read_backs_off_and_is_counted() {
    let exec = Arc::new(MockExecutor::default());
    *exec.unplaced.lock() = true;
    let (registers, runner) = runner(exec.clone());
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, Db(Uuid::from_u128(80)));
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let left = fired_once(&registers, &runner, &marker).await;
    assert!(left.at > 0);
    assert_eq!(registers.timers().invitation(&left).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
    assert_eq!(counted(&runner), 1);
    assert!(exec.purposes.lock().is_empty());
}

#[tokio::test]
async fn a_home_router_retirement_is_one_due_per_erase_and_fires_at_the_issuer() {
    use rtdb_attachment::due::AfterErase;

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(90));
    let after = AfterErase::router_retirement(issuer.0, 0x2a);
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "n");
    reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();
    reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();
    let marker = DueMarker::after_erase(pool.clone(), issuer, &after);
    assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
    assert_eq!(marker.db(), Some(issuer));
    assert_ne!(DueMarker::after_erase(pool.clone(), issuer, &AfterErase::router_retirement(issuer.0, 0x2b)).id, marker.id);
    let foreign = AfterErase::router_retirement(Uuid::from_u128(91), after.position);
    assert!(!marker.names_after_erase(issuer, &foreign));
    assert_eq!(reporter.arm_after_erase(issuer.0, foreign, issuer.0).await.unwrap_err().code, rtdb_cell_registers::errors::DUE_KEY);

    let timers = registers.timers();
    let armed: Vec<_> = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
        .filter(|work| work.marker == marker).collect();
    assert_eq!(armed.len(), 1, "armed again, the follow-up is the same due");
    runner.fire_work(&armed[0], false).await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![issuer]);
    assert_eq!(*exec.fired.lock(), vec![DuePurpose::AfterErase(after.clone())], "the fire carries the payload its marker names");
    assert!(!DuePurpose::AfterErase(after).is_pool_level(), "a follow-up reaches a writer, under a wake permit");
}

#[tokio::test]
async fn frame_destruction_is_one_due_per_member_at_the_issuer() {
    use rtdb_attachment::due::AfterErase;
    use rtdb_value::timestamp::Timestamp;

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(90));
    let after = |member| AfterErase::destroy_frames(issuer.0, 0x2a, Uuid::from_u128(member), Timestamp(25_001));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "n");
    for member in [90, 91, 91] {
        reporter.arm_after_erase(issuer.0, after(member), issuer.0).await.unwrap();
    }
    let marker = DueMarker::after_erase(pool.clone(), issuer, &after(91));
    assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
    assert_eq!((marker.at, marker.db()), (26, Some(issuer)));
    assert!(!marker.names_after_erase(issuer, &after(90)));
    let work: Vec<_> = registers.timers().due(&pool, &marker.prefix(), 26, 8).await.unwrap().into_iter()
        .filter(|work| work.marker == marker).collect();
    assert_eq!(work.len(), 1, "armed again, the review is the same due");
    runner.fire_work(&work[0], false).await.unwrap();
    assert_eq!(*exec.fired.lock(), vec![DuePurpose::AfterErase(after(91))]);
}

#[tokio::test]
async fn a_condemned_rewrite_is_due_at_the_readers_current_pool() {
    use rtdb_attachment::due::AfterErase;
    use rtdb_value::timestamp::Timestamp;

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let cell = Cell::new("cell");
    let reader_pool = Pool::new("p");
    let issuer_pool = Pool::new("issuer");
    let issuer = Db(Uuid::from_u128(90));
    let reader = Db(Uuid::from_u128(91));
    registers.control_records().publish_unnamed_route(&cell, &reader_pool, reader).await.unwrap();
    let after = AfterErase::rewrite_condemned(issuer.0, 0x2a, reader.0, "cell".into(), Timestamp(25_001));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), issuer_pool.clone(), "n");
    reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();
    reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();

    let marker = DueMarker::after_erase(reader_pool.clone(), reader, &after);
    assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
    assert_eq!(marker.at, 26);
    assert_eq!(marker.db(), Some(reader));
    let timers = registers.timers();
    assert!(timers.markers_of(&issuer_pool, &marker.id).await.unwrap().is_empty());
    assert!(timers.due(&reader_pool, &marker.prefix(), 25, 8).await.unwrap().is_empty());
    let [work] = timers.due(&reader_pool, &marker.prefix(), 26, 8).await.unwrap().try_into().ok().unwrap();
    runner.fire_work(&work, false).await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![reader]);
    assert_eq!(*exec.fired.lock(), vec![DuePurpose::AfterErase(after)]);
}

#[tokio::test]
async fn retired_payloads_refuse_before_relocation_move_wait_or_claim() {
    use rtdb_attachment::due::AfterErase;
    use rtdb_attachment::timer::DueTarget;
    use crate::due_queue::Invitation;

    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(79));

    for owner in [0, 2] {
        let exec = Arc::new(MockExecutor::default());
        *exec.move_fenced.lock() = true;
        let (registers, runner) = runner(exec.clone());
        let timers = registers.timers();
        let base = hold_timer(0, 90 + u128::from(owner));
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &base);
        row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &base, "n").await.unwrap();
        let stale = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();
        timers.clear(&marker).await.unwrap();

        let row = EventTimer { target: DueTarget::Shard(owner), ..base };
        row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();
        assert_ne!(work, stale);
        runner.fire_work(&stale, false).await.unwrap();

        assert!(timers.split(&pool, &marker.prefix()).await.unwrap());
        assert_eq!(runner.fire_work(&work, true).await.unwrap_err().code, rtdb_cell_registers::errors::EXTENSION_UNSUPPORTED);
        assert!(timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().contains(&work));
        assert_eq!(timers.invitation(&marker).await.unwrap(), Invitation::Armed { claim: None });
        assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row.clone())).await.unwrap_err().code,
            rtdb_cell_registers::errors::EXTENSION_UNSUPPORTED);
        assert!(exec.row_fires.lock().is_empty());
    }

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let timers = registers.timers();
    for (position, owed, owner, placed) in [
        (1, "RouterRetirement", DueTarget::Shard(0), 0),
        (2, "RouterRetirement", DueTarget::Unsharded, 7),
        (3, "PurgeLog", DueTarget::Unsharded, 0),
    ] {
        let marker = DueMarker::after_erase(pool.clone(), db, &AfterErase::router_retirement(db.0, position));
        let payload = serde_json::json!({ "position": position, "owed": owed, "owner": owner, "placed": placed, "database": db.0 });
        timers.arm_in_pool(&marker, "n", Some(&payload.to_string())).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap()
            .into_iter().find(|work| work.marker == marker).unwrap();
        assert_eq!(runner.fire_work(&work, false).await.unwrap_err().code, rtdb_cell_registers::errors::EXTENSION_UNSUPPORTED);
        assert_eq!(timers.invitation(&marker).await.unwrap(), Invitation::Armed { claim: None });
    }
    assert!(exec.row_fires.lock().is_empty());
    assert!(exec.fired.lock().is_empty());
}

#[tokio::test]
async fn a_retired_erase_key_does_not_strand_a_home_deadline_on_rebuild_or_repair() {
    use crate::due_queue::Invitation;
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_attachment::timer::DueTarget;

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(8));
    let retired = DueMarker {
        pool: pool.clone(), at: 0, kind: DueKind::AfterErase,
        id: format!("{issuer}.0000000000000011-p-s00000001-0000000000000007"),
    };
    let payload = serde_json::json!({
        "position": 17, "owed": "PurgeLog", "owner": DueTarget::Shard(1), "placed": 7, "database": issuer.0,
    });
    registers.timers().arm_in_pool(&retired, "n", Some(&payload.to_string())).await.unwrap();

    let row = hold_timer(0, 1);
    let home = DueMarker::of_row_deadline(pool.clone(), issuer, &row);
    let bucket = retired.prefix();
    assert_eq!(bucket.as_str(), "0111");
    assert_eq!(home.prefix(), bucket);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, issuer, &row, "n").await.unwrap();

    let restarted = DueStore::new(registers.directory().shared().space().clone());
    let store = restarted.directory().shared();
    let prefix = ControlFamily::DueTimeIndex.prefix(pool.as_str(), &[bucket.as_str()]).unwrap().into_string();
    let keys = store.list(&prefix, None, 3).await.unwrap().into_items();
    assert_eq!(keys.len(), 2);
    assert!(keys[0].starts_with(&format!("{prefix}00000000000000000000/after_erase/{}/", retired.id)));

    let timers = restarted.timers();
    assert_eq!(timers.invitation(&retired).await.unwrap(), Invitation::Armed { claim: None });
    let page = timers.armed_row_deadlines(&pool, (0, 0), None, 1, 1, RefusedDatabases(Vec::new()), |_, _| true).await.unwrap();
    assert!(page.deadlines.is_empty());
    let next = timers.armed_row_deadlines(&pool, (0, 0), page.resume.as_ref(), 1, 1, RefusedDatabases(Vec::new()), |_, _| true).await.unwrap();
    assert_eq!(next.deadlines[0].timer, row);

    let page = timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap();
    let rebuilt = page.work;
    assert_eq!(rebuilt.len(), 1);
    assert_eq!(rebuilt[0].marker, home);
    assert_eq!(page.strays.iter().map(|stray| (&stray.key, stray.unknown_kind)).collect::<Vec<_>>(), [(&keys[0], false)]);
    assert_eq!(store.list(&prefix, None, 3).await.unwrap().into_items(), keys);
    let repaired = timers.repair_page(&pool, &bucket, None, QueueScan::Repair, &mut String::new()).await.unwrap();
    assert_eq!(repaired.work, rebuilt);
    assert!(repaired.through.is_none());

    let page = timers.armed_row_deadlines(&pool, (0, 0), None, 1, 1, RefusedDatabases(Vec::new()), |_, _| true).await.unwrap();
    assert_eq!(page.deadlines[0].timer, row);

    runner.fire_work(&rebuilt[0], false).await.unwrap();
    assert_eq!(*exec.row_fires.lock(), vec![row.id]);
    assert_eq!(timers.invitation(&home).await.unwrap(), Invitation::Absent);
    assert_eq!(timers.invitation(&retired).await.unwrap(), Invitation::Armed { claim: None });
    assert_eq!(store.list(&prefix, None, 3).await.unwrap().into_items(), keys[..1], "nothing removes what this build cannot read");
    assert!(timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap().work.is_empty());
}

#[tokio::test]
async fn a_shard_hand_off_mid_fire_neither_double_fires_nor_loses_the_due() {
    let exec = Arc::new(MockExecutor::default());
    let old_owner = Arc::new(Owner(Mutex::new(true)));
    let (registers, old) = runner_with(exec.clone(), DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(), old_owner.clone());
    let new = DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: Pool::new("p"),
        node: NodeId::new("m"),
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::system::wall(),
        config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
        registers: registers.clone(),
        executor: exec.clone(),
        ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
    });
    let db = Db(Uuid::from_u128(77));
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    // The old owner claims the invitation and is mid-fire when ownership moves.
    let gate = exec.gate.acquire().await.unwrap();
    let firing = old.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    *old_owner.0.lock() = false;

    // The new owner acquires the shard while the old fire is in flight: the claimed generation does not fire again.
    new.fire_work(&work, false).await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![db]);
    let claimed = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap();
    assert_eq!(claimed.len(), 1, "the claim's successor is still queued, so the due is not lost");

    drop(gate);
    firing.await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![db], "exactly one fire");
    assert!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_runner_that_stops_mid_fire_leaves_the_due_to_the_next_owner_at_its_claim() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, old) = runner(exec.clone());
    let db = Db(Uuid::from_u128(78));
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    {
        let firing = old.fire_work(&work, false);
        tokio::pin!(firing);
        tokio::select! {
            biased;
            _ = &mut firing => panic!("the held fire finished early"),
            _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
        }
    }
    drop(gate);

    let successor = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().pop()
        .expect("a dropped fire leaves its claim's successor queued");
    let ceiling = i64::try_from(DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap().escalation_ceiling.as_millis()).unwrap();
    let now = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
    assert!(successor.at > now + ceiling / 2, "the successor comes due only when the claim lapses");
    let rebuilt = registers.timers().repair_page(&Pool::new("p"), &successor.prefix(), None, QueueScan::Acquire, &mut String::new()).await.unwrap().work;
    let next = rebuilt.into_iter().find(|work| work.marker == successor).expect("the next owner reconciles it from its shard");
    old.fire_work(&next, false).await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![db, db]);
    assert!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_node_that_drains_claims_nothing_and_leaves_the_due_free() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let db = Db(Uuid::from_u128(90));
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    assert!(runner.takes("shard", 0));
    runner.claims.close();
    assert!(!runner.takes("shard", 0), "the node ranks first and still gives the shard up");
    runner.fire_work(&work, false).await.unwrap();
    assert!(exec.purposes.lock().is_empty());
    assert_eq!(registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap(), vec![marker]);
    runner.claims.ended().await;
}

#[tokio::test]
async fn a_drain_gives_back_a_claim_whose_act_does_not_end() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let db = Db(Uuid::from_u128(91));
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    runner.claims.close();
    assert!(futures::poll!(std::pin::pin!(runner.claims.ended())).is_pending(), "the drain waits for the claim");
    let (fired, ()) = tokio::join!(firing, runner.claims.give_back());
    fired.unwrap();
    drop(gate);

    let free = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().pop().unwrap();
    assert!(free.at <= rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref()), "another node finds it due at once");
    assert_eq!(counted(&runner), 0);
}

#[tokio::test]
async fn an_act_that_fails_because_its_node_drains_is_given_back_and_not_counted() {
    let exec = Arc::new(MockExecutor::default());
    *exec.outcome.lock() = FireOutcome::Failed { error: "draining".into() };
    let (registers, runner) = runner(exec.clone());
    let db = Db(Uuid::from_u128(92));
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&Pool::new("p"), &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    runner.claims.close();
    drop(gate);
    firing.await.unwrap();

    let free = registers.timers().markers_of(&Pool::new("p"), &db.to_string()).await.unwrap().pop().unwrap();
    assert!(free.at <= rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref()));
    assert_eq!(counted(&runner), 0);
}

#[tokio::test]
async fn a_runner_fires_only_the_shards_it_owns_and_reconciles_a_shard_when_it_acquires_it() {
    let exec = Arc::new(MockExecutor::default());
    let owner = Arc::new(Owner(Mutex::new(false)));
    let (registers, runner) = runner_with(exec.clone(), DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(), owner.clone());
    let runner = Arc::new(runner);
    let db = Db(Uuid::from_u128(79));
    registers.timers().arm_in_pool(&DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, db), "elsewhere", None).await.unwrap();

    let cancellation = CancellationToken::new();
    let running = tokio::spawn(Arc::clone(&runner).run(cancellation.clone()));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(exec.purposes.lock().is_empty(), "a node that owns no shard fires nothing");

    *owner.0.lock() = true;
    registers.timer_notices().topology().notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while exec.purposes.lock().is_empty() { tokio::time::sleep(Duration::from_millis(10)).await; }
    }).await.expect("the acquired shard's invitation was armed by another node and is fired from its reconciliation");
    assert_eq!(*exec.purposes.lock(), vec![db]);
    cancellation.cancel();
    running.await.unwrap();
}

#[tokio::test]
async fn amendment_7_row_deadlines_defer_while_suspended_and_fire_after_resume() {
    let exec = Arc::new(MockExecutor::default());
    let (_registers, runner) = runner(exec.clone());
    let db = Db(Uuid::from_u128(3));
    let row = hold_timer(123_456, 99);

    *exec.head.lock() = HeadFireState::Suspended;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Deferred);
    assert!(exec.row_fires.lock().is_empty());

    *exec.head.lock() = HeadFireState::Cold;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row.clone())).await.unwrap(), FireOutcome::Done);
    assert_eq!(*exec.row_fires.lock(), vec![row.id]);

    *exec.head.lock() = HeadFireState::EndMoved;
    assert_eq!(runner.fire_purpose(db, &DuePurpose::RowDeadline(row)).await.unwrap(), FireOutcome::Superseded);
}

#[test]
fn t34_escalation_requires_non_zero_ceiling_and_caps_attempts() {
    assert!(DueRunnerConfig::new(3, Duration::from_secs(1), Duration::ZERO, 4, rtdb_log::ClockBounds::DEFAULT).is_err());
    let cfg = DueRunnerConfig::new(2, Duration::from_secs(1), Duration::from_secs(30), 4, rtdb_log::ClockBounds::DEFAULT).unwrap();
    let exec = Arc::new(MockExecutor::default());
    let (_registers, runner) = runner_with(exec, cfg, Arc::new(Owner(Mutex::new(true))));

    assert_eq!([1, 2, 3].map(|attempts| runner.retry_delay(attempts)), [1, 30, 30].map(Duration::from_secs));
}

#[tokio::test(start_paused = true)]
async fn cancellation_precedes_a_ready_review() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, Db(Uuid::from_u128(1)));
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    Arc::new(runner).run(stop).await;
    assert!(exec.purposes.lock().is_empty());
}

#[test]
fn in_memory_deadlines_queue_visits_only_due_keys() {
    let start = Instant::now();
    let second = Duration::from_secs(1);
    let park = start + Duration::from_secs(300);
    let mut queue = Deadlines::default();
    let mut slots = vec![None; 10];
    for key in 0..10 {
        let at = if key < 3 { start + second } else { park };
        assert_eq!(queue.schedule(key, &mut slots[key], at), key == 0);
    }
    assert!(queue.take_due(start).is_empty());
    assert_eq!(queue.take_due(start + second), vec![0, 1, 2]);
    assert_eq!(queue.next(), Some(park));
}

#[test]
fn timer_failure_counters_are_owner_held_and_isolated() {
    use crate::due_queue::DueKind;

    let first = TimerFailureCounters::default();
    let second = TimerFailureCounters::default();
    first.record(DueKind::Erasure, 1, false);
    first.record(DueKind::Erasure, crate::backoff::CAPPED_ATTEMPT, false);
    let first_erasure: Vec<_> = first.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
    let second_erasure: Vec<_> = second.totals().filter(|(kind, _, _)| *kind == DueKind::Erasure.as_str()).collect();
    assert_eq!(first_erasure, vec![("erasure", "backoff", 1), ("erasure", "capped", 1), ("erasure", "overdue", 0)]);
    assert_eq!(second_erasure, vec![("erasure", "backoff", 0), ("erasure", "capped", 0), ("erasure", "overdue", 0)]);
}

#[tokio::test(start_paused = true)]
async fn saturated_writers_leave_maintenance_due_without_blocking_collection() {
    use crate::due_queue::Invitation;

    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let timers = registers.timers();
    let db = Db(Uuid::from_u128(89));
    let _all = runner.wake_permits.acquire_many(runner.config.max_wake_concurrency as u32).await.unwrap();
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Maintenance, db);
    timers.arm_in_pool(&marker, "n", None).await.unwrap();
    let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();
    tokio::time::timeout(runner.config.escalation_ceiling * 2, runner.fire_work(&work, false)).await.unwrap().unwrap();
    let page = timers.repair_page(&pool, &marker.prefix(), None, QueueScan::Acquire, &mut String::new()).await.unwrap();
    let successor = page.work.into_iter().find(|item| item.marker.kind == DueKind::Maintenance).unwrap();
    assert_ne!(work.key(), successor.key());
    assert_eq!(timers.invitation(&successor.marker).await.unwrap(), Invitation::Armed { claim: None });
    assert!(exec.purposes.lock().is_empty());
    let collect = DuePurpose::Collect { due_at_micros: None };
    assert_eq!(runner.fire_purpose(db, &collect).await.unwrap(), FireOutcome::Done);
    assert_eq!(*exec.purposes.lock(), [db]);
}

#[tokio::test]
async fn an_archived_erase_receipt_arms_the_existing_collection_chain() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, _) = runner(exec);
    let pool = Pool::new("p");
    let database = Db(Uuid::from_u128(90));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "node");
    reporter.arm_erase_collection(database.0).await.unwrap();
    reporter.arm_erase_collection(database.0).await.unwrap();
    assert_eq!(
        registers.timers().markers_of(&pool, &database.to_string()).await.unwrap(),
        vec![DueMarker::of_db(pool, 0, DueKind::Collect, database)],
    );
}

#[tokio::test]
async fn a_restores_row_expiry_wakes_its_database_no_earlier_than_the_expiry() {
    let (registers, _) = runner(Arc::new(MockExecutor::default()));
    let (pool, database) = (Pool::new("p"), Db(Uuid::from_u128(91)));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "node");
    reporter.arm_row_expiry(database.0, 10_001).await.unwrap();
    assert_eq!(
        registers.timers().markers_of(&pool, &database.to_string()).await.unwrap(),
        vec![DueMarker::of_db(pool, 11, DueKind::RowExpiry, database)],
    );
}

/// The due of a restore stands until the restore is settled, and one that finds nothing to settle is spent at once.
#[tokio::test]
async fn a_restores_due_stands_until_the_restore_is_settled() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (pool, database) = (Pool::new("p"), Db(Uuid::from_u128(92)));
    let timers = registers.timers();
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "node");
    reporter.arm_restore(database.0, 0).await.unwrap();
    let armed = DueMarker::of_db(pool.clone(), 0, DueKind::Restore, database);
    assert_eq!(DueMarker::parse(&armed.key()).unwrap(), armed);

    let work = timers.due(&pool, &armed.prefix(), 0, 1).await.unwrap().pop().unwrap();
    *exec.outcome.lock() = FireOutcome::Failed { error: "the keepers do not answer".into() };
    runner.fire_work(&work, false).await.unwrap();
    let waiting = timers.markers_of(&pool, &database.to_string()).await.unwrap();
    assert!(matches!(waiting.as_slice(), [due] if due.kind == DueKind::Restore && due.at > 0), "{waiting:?}");

    let work = timers.due(&pool, &waiting[0].prefix(), i64::MAX, 1).await.unwrap().pop().unwrap();
    *exec.outcome.lock() = FireOutcome::Done;
    runner.fire_work(&work, false).await.unwrap();
    assert!(timers.markers_of(&pool, &database.to_string()).await.unwrap().is_empty());
    assert_eq!(*exec.purposes.lock(), [database, database]);
}

#[tokio::test]
async fn consumed_collect_and_interrupted_archive_claim_leave_exact_work_on_restart() {
    use rtdb_attachment::due::AfterErase;
    let (registers, first) = runner(Arc::new(MockExecutor::default()));
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(97));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "n");
    let timers = registers.timers();
    reporter.arm_erase_collection(issuer.0).await.unwrap();
    let collect = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, issuer);
    let work = timers.due(&pool, &collect.prefix(), 0, 1).await.unwrap().pop().unwrap();
    first.fire_work(&work, false).await.unwrap();
    assert!(timers.markers_of(&pool, collect.subject()).await.unwrap().is_empty());

    let archive = AfterErase::review_archive(issuer.0, 8);
    let marker = DueMarker::after_erase(pool.clone(), issuer, &archive);
    reporter.arm_after_erase(issuer.0, archive.clone(), issuer.0).await.unwrap();
    let old = timers.due(&pool, &marker.prefix(), 0, 1).await.unwrap().pop().unwrap();
    let claim = timers.retime(&old, 0, 10, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();
    drop(first);
    drop(reporter);
    let exec = Arc::new(MockExecutor::default());
    let restarted = DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: pool.clone(), node: NodeId::new("next"), registers: registers.clone(),
        monotonic: rtdb_effects::system::monotonic(), wall: rtdb_effects::system::wall(),
        config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(), executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
    });
    let mut recovered = Vec::new();
    for bucket in DueBucket::roots() {
        recovered.extend(timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap().work);
    }
    assert_eq!(recovered, [claim.work.clone()]);
    restarted.fire_work(&old, false).await.unwrap();
    assert!(exec.fired.lock().is_empty());
    let next = rtdb_cell_registers::timing::wall_millis(restarted.wall.as_ref()) + 3_600_000;
    *exec.outcome.lock() = FireOutcome::Later { at: next };
    restarted.fire_work(&claim.work, false).await.unwrap();
    let mut dispatched = archive.clone();
    dispatched.purpose = rtdb_attachment::due::AfterErasePurpose::ReviewArchive { turn: 2 };
    let purpose = DuePurpose::AfterErase(dispatched);
    assert_eq!(purpose.key(), DuePurpose::AfterErase(archive.clone()).key());
    assert!(purpose.is_pool_level());
    assert_eq!(*exec.fired.lock(), [purpose]);
    let mut retained = Vec::new();
    for bucket in DueBucket::roots() {
        retained.extend(timers.repair_page(&pool, &bucket, None, QueueScan::Acquire, &mut String::new()).await.unwrap().work);
    }
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].marker.at, next);
    let payload = timers.current_marker_name(&retained[0]).await.unwrap().unwrap();
    assert_eq!(AfterErase::decode_invitation(&payload).unwrap().unwrap().purpose,
        rtdb_attachment::due::AfterErasePurpose::ReviewArchive { turn: 2 });
    *exec.outcome.lock() = FireOutcome::Done;
    restarted.fire_work(&claim.work, false).await.unwrap();
    assert_eq!(exec.fired.lock().len(), 1);
    restarted.fire_work(&retained[0], false).await.unwrap();
    assert!(timers.markers_of(&pool, marker.subject()).await.unwrap().is_empty());
}

#[tokio::test]
async fn stale_archive_resolvers_cannot_pay_or_rewind_successive_repaired_turns() {
    use rtdb_attachment::due::{AfterErase, AfterErasePurpose};
    let (registers, _) = runner(Arc::new(MockExecutor::default()));
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(97));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "n");
    let archive = AfterErase::review_archive(issuer.0, 8);
    reporter.arm_after_erase(issuer.0, archive.clone(), issuer.0).await.unwrap();
    let timers = registers.timers();
    let mut stale = Vec::new();
    for turn in 1..=6 {
        let mut work = Vec::new();
        for shard in DueBucket::roots() {
            work.extend(timers.repair_page(&pool, &shard, None, QueueScan::Acquire, &mut String::new()).await.unwrap().work);
        }
        assert_eq!(work.len(), 1);
        let at = 100 * turn as i64;
        let claim = timers.retime(&work[0], 0, at, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();
        reporter.arm_after_erase(issuer.0, archive.clone(), issuer.0).await.unwrap();
        let held = timers.retime(&claim.work, 0, at + 1, Attempt::Renew).await.unwrap().unwrap();
        stale.push(claim.work);
        let successor = if turn % 2 == 0 {
            let next = timers.retime_fire(&held.work, at + 2, at + 3, Attempt::Retry { now: at + 2 }).await.unwrap().unwrap();
            stale.push(held.work);
            next.work
        } else {
            held.work
        };
        for lost in &stale {
            timers.settle(lost, at + 4).await.unwrap();
            assert!(timers.retime(lost, 0, at + 5, Attempt::Succeeded).await.unwrap().is_none());
        }
        let name = timers.current_marker_name(&successor).await.unwrap().unwrap();
        let current = AfterErase::decode_invitation(&name).unwrap().unwrap();
        assert_eq!(current.purpose, AfterErasePurpose::ReviewArchive { turn });
        stale.push(successor);
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_archive_or_member_yields_and_rearming_never_resets_a_claimed_turn() {
    use rtdb_attachment::due::{AfterErase, AfterErasePurpose};
    use crate::due_queue::Invitation;
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(97));
    let reporter = CellDueReporter::new(registers.clone(), Cell::new("cell"), pool.clone(), "n");
    let timers = registers.timers();
    let archive = AfterErase::review_archive(issuer.0, 8);
    let member = AfterErase::destroy_frames(issuer.0, 8, Uuid::from_u128(98), rtdb_value::timestamp::Timestamp(0));
    for after in [archive.clone(), member] {
        let marker = DueMarker::after_erase(pool.clone(), issuer, &after);
        reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == marker).unwrap();
        let gate = exec.gate.acquire().await.unwrap();
        tokio::time::timeout(runner.config.escalation_ceiling * 2, runner.fire_work(&work, false)).await.unwrap().unwrap();
        drop(gate);
        let held = timers.markers_of(&pool, marker.subject()).await.unwrap();
        let waiting = held.iter().find(|item| item.id == marker.id).unwrap();
        assert_eq!(timers.invitation(waiting).await.unwrap(), Invitation::Armed { claim: None });
        let queued = timers.due(&pool, &waiting.prefix(), Millis::MAX, 8).await.unwrap().into_iter()
            .find(|work| &work.marker == waiting).unwrap();
        let claim = timers.retime(&queued, 0, 100, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();
        reporter.arm_after_erase(issuer.0, after.clone(), issuer.0).await.unwrap();
        let renewed = timers.retime(&claim.work, 0, 110, Attempt::Renew).await.unwrap().unwrap();
        let name = timers.current_marker_name(&renewed.work).await.unwrap().unwrap();
        let current = AfterErase::decode_invitation(&name).unwrap().unwrap();
        if after == archive {
            assert_eq!(current.purpose, AfterErasePurpose::ReviewArchive { turn: 2 });
        } else {
            assert_eq!(current, after);
        }
        assert!(timers.retime(&queued, 0, 120, Attempt::Wait).await.unwrap().is_none());
    }
}

async fn apply_report(runner: &DueRunner, db: Db, position: ReportPosition, set: DueSet) -> Result<ApplyReportOutcome> {
    report_due(&runner.registers, &runner.cell, &runner.pool, runner.node.as_str(), db, position, set).await
}

#[tokio::test]
async fn a_report_while_a_claim_runs_is_absorbed_by_the_claim_and_fires_again_after_it() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(90));
    let collect = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
    apply_report(&runner, db, ReportPosition::sealed(1, Lsn(5)), collect.clone()).await.unwrap();
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
    let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
        .find(|work| work.marker == marker).unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    apply_report(&runner, db, ReportPosition::sealed(2, Lsn(6)), collect.clone()).await.unwrap();
    apply_report(&runner, db, ReportPosition::sealed(3, Lsn(7)), collect).await.unwrap();
    assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().len(), 1, "one chain while the claim runs");

    drop(gate);
    firing.await.unwrap();
    let after = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
    assert_eq!(after.len(), 1, "the reports the claim absorbed fire again, as one item");
    assert_eq!(registers.timers().invitation(&after[0]).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
}

/// A roll that lost its writer armed it. While every open is refused the tries grow apart, and the first writer ends it.
#[tokio::test]
async fn the_due_of_a_lost_writer_backs_off_while_its_open_is_refused_and_ends_with_a_writer() {
    let exec = Arc::new(MockExecutor::default());
    *exec.outcome.lock() = FireOutcome::Failed { error: "refused".into() };
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(96));
    let mut marker = DueMarker::of_db(pool.clone(), 0, DueKind::Awake, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let now = || rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
    let mut waits = Vec::new();
    for _ in 0..4 {
        let before = now();
        marker = fired_once(&registers, &runner, &marker).await;
        waits.push(marker.at - before);
    }
    assert!(waits[0] > 0 && waits[3] >= 4 * waits[0], "{waits:?}");
    *exec.outcome.lock() = FireOutcome::Done;
    let work = registers.timers().due(&pool, &marker.prefix(), Millis::MAX, 64).await.unwrap().pop().unwrap();
    runner.fire_work(&work, false).await.unwrap();
    assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_failing_item_backs_off_as_one_chain_whatever_the_report_rate() {
    let exec = Arc::new(MockExecutor::default());
    *exec.outcome.lock() = FireOutcome::Failed { error: "down".into() };
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(91));
    let collect = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
    apply_report(&runner, db, ReportPosition::sealed(1, Lsn(5)), collect.clone()).await.unwrap();
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
    let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
        .find(|work| work.marker == marker).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    let backed_off = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
    for version in 2..10 {
        apply_report(&runner, db, ReportPosition::sealed(version, Lsn(version + 4)), collect.clone()).await.unwrap();
    }
    assert_eq!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap(), backed_off, "reports neither add a chain nor re-time the back-off");
    assert_eq!(*exec.purposes.lock(), vec![db]);
}

#[tokio::test]
async fn reconciling_row_deadlines_keeps_a_claimed_deadline_and_clears_only_one_no_longer_armed() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, _runner) = runner(exec);
    let pool = Pool::new("p");
    let timers = registers.timers();
    let db = Db(Uuid::from_u128(92));
    let row = hold_timer(0, 93);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    let work = timers.due(&pool, &marker.prefix(), 0, 8).await.unwrap().into_iter()
        .find(|work| work.marker == marker).unwrap();
    let claim = timers.retime(&work, 0, 60_000, Attempt::Claim { by: &NodeId::new("n") }).await.unwrap().unwrap();

    let stored = timers.listed_row_deadlines(&pool, db).await.unwrap();
    row_deadlines::reconcile_timers(&registers, &Cell::new("cell"), &pool, db, &stored, std::slice::from_ref(&row), "n").await.unwrap();
    assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [claim.work.marker.clone()], "the claimed successor stands");
    assert!(matches!(timers.invitation(&claim.work.marker).await.unwrap(),
        crate::due_queue::Invitation::Armed { claim: Some(held) } if held.rearmed));

    let stored = timers.listed_row_deadlines(&pool, db).await.unwrap();
    row_deadlines::reconcile_timers(&registers, &Cell::new("cell"), &pool, db, &stored, &[], "n").await.unwrap();
    assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
}

/// The review of an erase lists a timer and reads a head that does not name it. A restore then arms the same event again,
/// and the review clears only what it listed. The control is `RTDB.Erase.DeadlineTimers.a_clear_that_compares_nothing_loses_a_timer`.
#[tokio::test]
async fn a_review_does_not_clear_a_deadline_that_a_restore_armed_again_since() {
    let (registers, _runner) = runner(Arc::new(MockExecutor::default()));
    let pool = Pool::new("p");
    let timers = registers.timers();
    let db = Db(Uuid::from_u128(94));
    let row = hold_timer(5_000_000, 95);
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let review = timers.listed_row_deadlines(&pool, db).await.unwrap();
    let [listed] = review.as_slice() else { panic!("one timer is stored") };

    // The timer already stands, so this arm changes nothing but the register's write.
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    assert!(!timers.clear_listed(listed).await.unwrap());
    row_deadlines::reconcile_timers(&registers, &Cell::new("cell"), &pool, db, &review, &[], "n").await.unwrap();
    assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [marker.clone()], "an older reconciliation keeps it too");

    let review = timers.listed_row_deadlines(&pool, db).await.unwrap();
    assert!(timers.clear_listed(&review[0]).await.unwrap());
    assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
    assert!(timers.clear_listed(&review[0]).await.unwrap(), "a repeat finds it gone");
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    assert!(!timers.clear_listed(&review[0]).await.unwrap(), "a timer armed after the clear is another write");
}

#[tokio::test]
async fn a_reconciliation_keeps_the_fired_entry_of_an_armed_deadline_whose_fire_can_still_land() {
    use crate::fired_dues::FiredDue;

    let (registers, _runner) = runner(Arc::new(MockExecutor::default()));
    let (pool, db, fired) = (Pool::new("p"), Db(Uuid::from_u128(96)), registers.fired_dues());
    let timer = hold_timer(0, 97);
    fired.record(&pool, &FiredDue { db, timer: timer.clone() }).await.unwrap();
    let recorded = fired.of_database(&pool, db, 8).await.unwrap();
    let stored = fired.listed_of(&pool, db).await.unwrap();
    fired.reconcile(&pool, db, &stored, &[], std::slice::from_ref(&timer)).await.unwrap();
    assert_eq!(fired.of_database(&pool, db, 8).await.unwrap(), recorded);
    fired.reconcile(&pool, db, &[], &[], &[]).await.unwrap();
    assert_eq!(fired.of_database(&pool, db, 8).await.unwrap(), recorded, "an entry recorded after the listing stays");
    fired.reconcile(&pool, db, &stored, &[], &[]).await.unwrap();
    assert!(fired.of_database(&pool, db, 8).await.unwrap().is_empty());
}

async fn fired_once(registers: &DueStore, runner: &DueRunner, marker: &DueMarker) -> DueMarker {
    let work = registers.timers().due(&marker.pool, &marker.prefix(), Millis::MAX, 64).await.unwrap().into_iter()
        .find(|work| work.marker == *marker).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    let mut left = registers.timers().markers_of(&marker.pool, marker.subject()).await.unwrap();
    assert_eq!(left.len(), 1, "the item stays one chain");
    left.pop().unwrap()
}

fn counted(runner: &DueRunner) -> u64 { runner.failures().totals().map(|(_, _, total)| total).sum() }

#[tokio::test]
async fn a_pool_move_fence_keeps_the_source_due_queued_before_and_during_its_act() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(95));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
    let timers = registers.timers();
    timers.arm_in_pool(&marker, "n", None).await.unwrap();

    *exec.move_fenced.lock() = true;
    let pending = fired_once(&registers, &runner, &marker).await;
    assert!(exec.purposes.lock().is_empty());
    assert_eq!(
        timers.invitation(&pending).await.unwrap(),
        crate::due_queue::Invitation::Armed { claim: None },
    );

    *exec.move_fenced.lock() = false;
    let work = timers.due(&pool, &pending.prefix(), Millis::MAX, 8).await.unwrap().pop().unwrap();
    let gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }

    *exec.move_fenced.lock() = true;
    drop(gate);
    firing.await.unwrap();
    assert_eq!(*exec.purposes.lock(), [db]);
    let queued = timers.markers_of(&pool, marker.subject()).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(
        timers.invitation(&queued[0]).await.unwrap(),
        crate::due_queue::Invitation::Armed { claim: None },
    );
    assert_eq!(counted(&runner), 0);
}

#[tokio::test]
async fn an_act_that_asks_to_fire_later_is_deferred_or_not_yet_waits_without_counting_a_failure() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(95));
    let wanted = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref()) + 3_600_000;
    *exec.outcome.lock() = FireOutcome::Later { at: wanted };
    let mut marker = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    for _ in 0..3 {
        marker = fired_once(&registers, &runner, &marker).await;
        assert_eq!(marker.at, wanted, "the act's requested time, not a back-off");
    }
    assert_eq!(counted(&runner), 0);

    let ceiling = millis(DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap().escalation_ceiling);
    for waiting in [FireOutcome::Deferred, FireOutcome::NotYet, FireOutcome::NotYet] {
        *exec.outcome.lock() = waiting;
        let before = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
        marker = fired_once(&registers, &runner, &marker).await;
        assert!(marker.at >= before + ceiling, "a deferred or not-yet item is re-checked at the ceiling");
        assert_eq!(registers.timers().invitation(&marker).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
    }
    assert_eq!(counted(&runner), 0);
    *exec.outcome.lock() = FireOutcome::Failed { error: "outage".into() };
    fired_once(&registers, &runner, &marker).await;
    assert_eq!(counted(&runner), 1, "only a failed act counts");
}

struct SetWall(std::sync::atomic::AtomicI64);

impl WallClock for SetWall {
    fn now(&self) -> logkeeper_effects::WallTime {
        logkeeper_effects::WallTime::from_micros(self.0.load(Ordering::SeqCst) * 1_000)
    }
}

/// The time that a wrong clock set shows by the wait that it was set for, whichever clock is the wrong one.
#[tokio::test]
async fn a_due_that_a_clock_far_ahead_postponed_waits_no_longer_than_it_was_meant_to() {
    let (now, year) = (1_000_000, 365 * 86_400_000);
    let exec = Arc::new(MockExecutor::default());
    let registers = DueStore::in_memory();
    let wall = Arc::new(SetWall(std::sync::atomic::AtomicI64::new(now + year)));
    let runner = DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: Pool::new("p"), node: NodeId::new("n"), registers: registers.clone(),
        monotonic: rtdb_effects::system::monotonic(), wall: wall.clone(),
        config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
        executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
    });
    let timers = registers.timers();
    let marker = DueMarker::of_db(Pool::new("p"), 0, DueKind::Erasure, Db(Uuid::from_u128(98)));
    timers.arm_in_pool(&marker, "n", None).await.unwrap();
    *exec.outcome.lock() = FireOutcome::NotYet;
    let postponed = fired_once(&registers, &runner, &marker).await;
    assert_eq!(postponed.at, now + year + 60_000);

    wall.0.store(now, Ordering::SeqCst);
    let back = fired_once(&registers, &runner, &postponed).await;
    assert_eq!(back.at, now + 60_000, "it waits its wait once more, and nothing fired");
    assert_eq!(exec.purposes.lock().len(), 1);
    let far = timers.due(&back.pool, &back.prefix(), i64::MAX, 1).await.unwrap().pop().unwrap();
    assert!(!runner.stands_ahead(&far, now) && !runner.stands_ahead(&far, now - 1_000));

    wall.0.store(back.at, Ordering::SeqCst);
    *exec.outcome.lock() = FireOutcome::Done;
    runner.fire_work(&far, false).await.unwrap();
    assert!(timers.markers_of(&back.pool, back.subject()).await.unwrap().is_empty());
    // A pass that a clock far ahead armed carries its wait too.
    let pass = crate::database_dues::DatabaseDue::after(&Pool::new("p"), Db(Uuid::from_u128(99)), DueKind::Maintenance, now + year, 5_000, "n");
    timers.arm_database_due(&Pool::new("p"), &pass).await.unwrap();
    wall.0.store(now, Ordering::SeqCst);
    let fired = exec.purposes.lock().len();
    let armed = DueMarker::of_db(Pool::new("p"), now + year + 5_000, DueKind::Maintenance, Db(Uuid::from_u128(99)));
    let pass = fired_once(&registers, &runner, &armed).await;
    assert_eq!((pass.at, exec.purposes.lock().len()), (now + 5_000, fired));
    // One that stands at a deadline is never judged by a clock.
    let armed = DueMarker::of_db(Pool::new("p"), now + 10 * year, DueKind::PinExpiry, Db(Uuid::from_u128(98)));
    timers.arm_in_pool(&armed, "n", None).await.unwrap();
    let work = timers.due(&armed.pool, &armed.prefix(), i64::MAX, 1).await.unwrap().pop().unwrap();
    assert!(!runner.stands_ahead(&work, 0));
}

#[tokio::test]
async fn a_clock_that_is_ahead_and_one_that_is_behind_do_not_change_when_a_fork_expires() {
    let registers = DueStore::in_memory();
    let timers = registers.timers();
    let (now, expires, year) = (10_000_000, 10_070_000, 365 * 86_400_000);
    for (kind, id, owed) in [(DueKind::Fork, 95, expires), (DueKind::Collect, 96, expires - 600_000)] {
        let marker = DueMarker::of_db(Pool::new("p"), expires, kind, Db(Uuid::from_u128(id)));
        timers.arm_in_pool(&marker, "n", None).await.unwrap();
        let work = timers.due(&marker.pool, &marker.prefix(), i64::MAX, 1).await.unwrap().pop().unwrap();
        // A node far ahead fires it early, a right one brings it back to its expiry, and one ten minutes behind reads it.
        let ahead = timers.retime(&work, now + year, now + year + 60_000, Attempt::Wait).await.unwrap().unwrap().work;
        let right = timers.bring_back(&ahead, now).await.unwrap().unwrap();
        assert_eq!(right.marker.at, expires);
        let behind = timers.bring_back(&right, now - 600_000).await.unwrap().unwrap();
        assert_eq!(behind.marker.at, expires - 600_000);
        assert_eq!(timers.marker_deadline(&behind.marker).await.unwrap(), owed, "{}", kind.as_str());
    }
}

#[tokio::test]
async fn a_due_that_cannot_be_claimed_is_counted_and_forgotten_once_it_fires() {
    let (_registers, runner) = runner(Arc::new(MockExecutor::default()));
    let due = DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, Db(Uuid::from_u128(97)));
    let refused = Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, "no payload");
    let counted = || runner.failures().totals().filter(|(kind, _, _)| *kind == "collect").map(|(_, _, total)| total).sum::<u64>();
    runner.refusals(&due, Some(&refused));
    runner.refusals(&due, Some(&refused));
    assert_eq!(counted(), 2);
    assert_eq!(runner.refused.lock().values().map(|tries| tries.failures).collect::<Vec<_>>(), [2]);
    runner.refusals(&due, None);
    assert!(runner.refused.lock().is_empty() && counted() == 2);
}

/// Each step fires the due at a time (milliseconds) with an outcome, and names how many failures were overdue so far.
#[tokio::test]
async fn a_due_that_fails_for_an_hour_without_a_success_counts_as_overdue() {
    let hour = FAILING_AFTER;
    let failed = || FireOutcome::Failed { error: "outage".into() };
    let start = 10 * hour;
    for (kind, tells) in [(DueKind::Collect, true), (DueKind::Dispose, true), (DueKind::Erasure, false), (DueKind::Restore, false)] {
        let exec = Arc::new(MockExecutor::default());
        let registers = DueStore::in_memory();
        let wall = Arc::new(SetWall(std::sync::atomic::AtomicI64::new(0)));
        let runner = DueRunner::new(DueRunnerParts {
            budget: Default::default(),
            cell: Cell::new("cell"), pool: Pool::new("p"), node: NodeId::new("n"), registers: registers.clone(),
            monotonic: rtdb_effects::system::monotonic(), wall: wall.clone(),
            config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
            executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
        });
        let mut marker = DueMarker::of_db(Pool::new("p"), 0, kind, Db(Uuid::from_u128(98)));
        registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
        let overdue = || runner.failures().totals()
            .find(|(name, phase, _)| (*name, *phase) == (kind.as_str(), "overdue")).unwrap().2;
        let mut steps: Vec<_> = (0..5).map(|n| (start + n, failed(), 0)).collect();
        // The due was armed ten hours before its first failure, which says nothing about how long it fails.
        steps.extend([
            (start + hour - 1, failed(), 0),
            (start + hour, failed(), 1),
            (start + hour + 1, FireOutcome::NotYet, 1),
            (start + hour + 2, failed(), 2),
        ]);
        if kind != DueKind::Restore {
            steps.push((start + 2 * hour, FireOutcome::Later { at: start + 2 * hour }, 2));
            steps.extend((0..6).map(|n| (start + 3 * hour + n, failed(), 2)));
            steps.push((start + 4 * hour, failed(), 3));
        }
        for (at, outcome, expected) in steps {
            wall.0.store(at, Ordering::SeqCst);
            *exec.outcome.lock() = outcome;
            marker = fired_once(&registers, &runner, &marker).await;
            assert_eq!(overdue(), if tells { expected } else { 0 }, "{kind:?} at {at}");
        }
    }
}

/// An unbound database can wait lawfully, so it tells after a day and then once a week, although it fails each minute.
#[tokio::test]
async fn an_unbound_database_that_cannot_end_tells_after_a_day_and_then_once_a_week() {
    let (minute, day) = (60_000, 24 * FAILING_AFTER);
    let exec = Arc::new(MockExecutor::default());
    let registers = DueStore::in_memory();
    let start = 10 * day;
    let wall = Arc::new(SetWall(std::sync::atomic::AtomicI64::new(start)));
    let runner = DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: Pool::new("p"), node: NodeId::new("n"), registers: registers.clone(),
        monotonic: rtdb_effects::system::monotonic(), wall: wall.clone(),
        config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
        executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
    });
    *exec.outcome.lock() = FireOutcome::Failed { error: "outage".into() };
    let mut marker = DueMarker::of_db(Pool::new("p"), start, DueKind::Unbound, Db(Uuid::from_u128(99)));
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    for _ in 0..5 {
        wall.0.store(marker.at, Ordering::SeqCst);
        marker = fired_once(&registers, &runner, &marker).await;
    }
    let count = || runner.failures().totals().find(|(kind, phase, _)| (*kind, *phase) == ("unbound", "overdue")).unwrap().2;
    let mut told = Vec::new();
    for n in 1..=15 {
        // The last failure before the day is full, the one that fills it, and the next.
        for at in [n * day - minute, n * day, n * day + minute] {
            let before = count();
            wall.0.store(start + at, Ordering::SeqCst);
            marker = fired_once(&registers, &runner, &marker).await;
            if count() != before { told.push(at); }
        }
    }
    assert_eq!(told, [day, 8 * day, 15 * day]);
}

#[tokio::test]
async fn a_register_disposal_the_control_process_routes_to_another_owner_is_re_routed_without_counting_a_failure() {
    let exec = Arc::new(MockExecutor::default());
    *exec.disposal.lock() = Disposal::NotOwner;
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(96));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let before = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
    let rerouted = fired_once(&registers, &runner, &marker).await;
    assert_eq!(exec.disposals.lock().len(), 1);
    assert!(rerouted.at >= before + millis(BUCKET_REVIEW_EVERY));
    assert!(rerouted.at < before + millis(DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap().escalation_ceiling), "re-routed after a shard review, not backed off");
    assert_eq!(counted(&runner), 0);
    assert_eq!(registers.timers().invitation(&rerouted).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
}

#[tokio::test]
async fn an_act_longer_than_its_claim_runs_to_its_end_while_the_runner_renews_the_claim() {
    let exec = Arc::new(MockExecutor::default());
    let ceiling = Duration::from_millis(200);
    let config = DueRunnerConfig::new(5, Duration::from_millis(10), ceiling, 4, rtdb_log::ClockBounds::DEFAULT).unwrap();
    let (registers, runner) = runner_with(exec.clone(), config, Arc::new(Owner(Mutex::new(true))));
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(97));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    let first = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().pop().unwrap();
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the act outlived its claim and was cut short"),
        () = tokio::time::sleep(ceiling * 3) => {}
    }
    let held = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap();
    assert_eq!(held.len(), 1);
    assert!(held[0].at > first.at, "the claim was renewed past its first lapse");
    let now = rtdb_cell_registers::timing::wall_millis(rtdb_effects::system::wall().as_ref());
    assert!(held[0].at > now, "a renewed claim never comes due while its act runs");
    let crate::due_queue::Invitation::Armed { claim: Some(claim) } = registers.timers().invitation(&held[0]).await.unwrap() else {
        panic!("the renewed successor keeps its claim");
    };
    assert_eq!(claim.node, NodeId::new("n"));

    drop(gate);
    firing.await.unwrap();
    assert_eq!(*exec.purposes.lock(), vec![db], "the act ran once, to its end");
    assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty(), "the finished act settles its last claim");
}

#[tokio::test]
async fn an_act_whose_claim_is_retired_while_it_runs_stops_and_settles_nothing() {
    let exec = Arc::new(MockExecutor::default());
    let ceiling = Duration::from_millis(200);
    let config = DueRunnerConfig::new(5, Duration::from_millis(10), ceiling, 4, rtdb_log::ClockBounds::DEFAULT).unwrap();
    let (registers, runner) = runner_with(exec.clone(), config, Arc::new(Owner(Mutex::new(true))));
    let pool = Pool::new("p");
    let db = Db(Uuid::from_u128(98));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let work = registers.timers().due(&pool, &marker.prefix(), 0, 8).await.unwrap().pop().unwrap();

    let _gate = exec.gate.acquire().await.unwrap();
    let firing = runner.fire_work(&work, false);
    tokio::pin!(firing);
    tokio::select! {
        biased;
        _ = &mut firing => panic!("the held fire finished early"),
        _ = async { while exec.purposes.lock().is_empty() { tokio::task::yield_now().await; } } => {}
    }
    let claimed = registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().pop().unwrap();
    registers.timers().clear(&claimed).await.unwrap();
    tokio::time::timeout(ceiling * 2, &mut firing).await.expect("the act stops at its next renewal").unwrap();
    assert!(registers.timers().markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn one_slow_claim_yields_the_shard_but_two_fill_both_slots() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let marker = |id| DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(id)));
    let shard = marker(1).prefix();
    let timers = registers.timers();
    let gate = exec.gate.acquire().await.unwrap();
    for due in (1..).map(marker).filter(|due| due.prefix() == shard).take(3) {
        timers.arm_in_pool(&due, "n", None).await.unwrap();
    }
    let stop = CancellationToken::new();
    let (_review, receiver) = watch::channel(RangeRevisions::new());
    let grant = BucketGrant { split: false, stop: stop.clone() };
    let lease = test_lease(&runner);
    let tenure = tokio::spawn(Arc::new(runner).serve_bucket(shard, grant, receiver, lease, Rotation::default(), None));
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
        while exec.purposes.lock().len() < 2 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
    assert_eq!(exec.purposes.lock().len(), 2);
    drop(gate);
    tokio::time::timeout(BUCKET_REVIEW_EVERY, async {
        while exec.purposes.lock().len() < 3 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    stop.cancel();
    tenure.await.unwrap();
    assert_eq!(exec.purposes.lock().iter().copied().collect::<BTreeSet<_>>().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn rank_churn_carries_one_stall_and_never_opens_a_third_slot() {
    let exec = Arc::new(MockExecutor::default());
    let owner = Arc::new(Owner(Mutex::new(true)));
    let config = DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap();
    let (registers, runner) = runner_with(exec.clone(), config, owner.clone());
    let pool = Pool::new("p");
    let marker = |id, kind| DueMarker::of_db(pool.clone(), 0, kind, Db(Uuid::from_u128(id)));
    let first = marker(1, DueKind::Collect);
    let shard = first.prefix();
    let timers = registers.timers();
    let gate = exec.gate.acquire().await.unwrap();
    timers.arm_in_pool(&first, "n", None).await.unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(Arc::new(runner).run(stop.clone()));
    let wait_for = |count| {
        let exec = exec.clone();
        async move {
            tokio::time::timeout(BUCKET_REVIEW_EVERY * 4, async {
                while exec.purposes.lock().len() < count { tokio::time::sleep(Duration::from_millis(50)).await; }
            }).await.unwrap();
        }
    };
    wait_for(1).await;
    *owner.0.lock() = false;
    tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
    let healthy = (2..).map(|id| marker(id, DueKind::Maintenance)).find(|due| due.prefix() == shard).unwrap();
    timers.arm_in_pool(&healthy, "n", None).await.unwrap();
    *owner.0.lock() = true;
    wait_for(2).await;
    assert_eq!(exec.purposes.lock()[1], healthy.db().unwrap());

    let blocked: Vec<_> = (2..).map(|id| marker(id, DueKind::Collect))
        .filter(|due| due.prefix() == shard).take(2).collect();
    for due in &blocked { timers.arm_in_pool(due, "n", None).await.unwrap(); }
    wait_for(3).await;
    for rank in [false, true, false, true] {
        *owner.0.lock() = rank;
        tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
        assert_eq!(exec.purposes.lock().len(), 3);
    }
    let independent = (2..).map(|id| marker(id, DueKind::Maintenance)).find(|due| due.prefix() != shard).unwrap();
    timers.arm_in_pool(&independent, "n", None).await.unwrap();
    wait_for(4).await;
    assert_eq!(exec.purposes.lock()[3], independent.db().unwrap());
    stop.cancel();
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    drop(gate);
    tokio::time::timeout(BUCKET_REVIEW_EVERY, task).await.unwrap().unwrap();
    assert_eq!(exec.purposes.lock().len(), 4);
    let mut unclaimed = 0;
    for due in &blocked {
        if matches!(timers.invitation(due).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None }) {
            unclaimed += 1;
        }
    }
    assert_eq!(unclaimed, 1);
}

#[tokio::test]
async fn a_tenure_that_loses_its_shard_mid_batch_fires_nothing_more_from_it() {
    let exec = Arc::new(MockExecutor::default());
    let owner = Arc::new(Owner(Mutex::new(true)));
    let (registers, runner) = runner_with(exec.clone(), DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(), owner.clone());
    let runner = Arc::new(runner);
    let pool = Pool::new("p");
    let first = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(99)));
    let second = (100..).map(|id| DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(id))))
        .find(|other| other.prefix() == first.prefix()).unwrap();
    registers.timers().arm_in_pool(&first, "n", None).await.unwrap();
    registers.timers().arm_in_pool(&second, "n", None).await.unwrap();

    let gate = exec.gate.acquire().await.unwrap();
    let (_review_ranges, review_range) = watch::channel(RangeRevisions::new());
    let grant = BucketGrant { split: false, stop: CancellationToken::new() };
    let tenure = tokio::spawn(Arc::clone(&runner).serve_bucket(first.prefix(), grant, review_range, test_lease(&runner), Rotation::default(), None));
    tokio::time::timeout(Duration::from_secs(5), async {
        while exec.purposes.lock().is_empty() { tokio::time::sleep(Duration::from_millis(5)).await; }
    }).await.expect("the batch's first item fires");
    *owner.0.lock() = false;
    drop(gate);
    tokio::time::timeout(Duration::from_secs(5), tenure).await.expect("the tenure ends once it no longer ranks first").unwrap();

    let fired = exec.purposes.lock().clone();
    assert_eq!(fired.len(), 1, "the rest of the batch is left to the shard's next owner");
    let unfired = if fired[0] == first.db().unwrap() { &second } else { &first };
    let left = registers.timers().markers_of(&pool, unfired.subject()).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(registers.timers().invitation(&left[0]).await.unwrap(), crate::due_queue::Invitation::Armed { claim: None });
}

#[test]
fn retired_scope_and_router_markers_refuse_at_queue_selection() {
    let pool = Pool::new("p");
    let issuer = Db(Uuid::from_u128(8));
    for (kind, token) in [
        (crate::due_queue::DueKind::ScopeJob, "c0000000000000011-s00000001-00000000000000000000000000000009"),
        (crate::due_queue::DueKind::ScopeJob, "z0000000000000000-s00000001-00000000000000000000000000000009"),
        (crate::due_queue::DueKind::AfterErase, "0000000000000011-p-s00000001-0000000000000007"),
    ] {
        let marker = DueMarker { pool: pool.clone(), at: 42, kind, id: format!("{issuer}.{token}") };
        assert_eq!(DueMarker::parse(&marker.key()).unwrap_err().code, rtdb_cell_registers::errors::DUE_KEY);
    }
}

#[test]
fn timer_failures_report_under_the_recorded_kind_and_phase() {
    use crate::{backoff::CAPPED_ATTEMPT, due_queue::DueKind};

    for kind in DueKind::ALL {
        let counters = TimerFailureCounters::default();
        counters.record(kind, 0, false);
        counters.record(kind, CAPPED_ATTEMPT, false);
        counters.record(kind, CAPPED_ATTEMPT, false);
        counters.record(kind, CAPPED_ATTEMPT, true);
        assert_eq!(
            counters.totals().filter(|(_, _, count)| *count != 0).collect::<Vec<_>>(),
            [(kind.as_str(), "backoff", 1), (kind.as_str(), "capped", 2), (kind.as_str(), "overdue", 1)],
        );
    }
}

#[tokio::test]
async fn staging_wait_retimes_only_its_child_and_rejects_a_swapped_attempt() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let pool = Pool::new("p");
    let timers = registers.timers();
    let marker = |child, attempt| {
        let db = Db(Uuid::from_u128(child));
        let mut item = DueMarker::of_db(pool.clone(), 0, DueKind::ForkStaging, db);
        item.id = format!("{db}.{}", Uuid::from_u128(attempt).simple());
        item
    };
    let a = marker(81, 91);
    let b = marker(82, 92);
    let swapped = marker(83, 93);
    for (item, payload) in [(&a, 91), (&b, 92), (&swapped, 91)] {
        let token = Uuid::from_u128(payload).simple().to_string();
        timers.arm_in_pool(item, "n", Some(&token)).await.unwrap();
    }
    *exec.outcome.lock() = FireOutcome::NotYet;
    let pending = fired_once(&registers, &runner, &a).await;
    assert!(pending.at > a.at);
    assert_eq!(pending.id, a.id);
    let pending = fired_once(&registers, &runner, &pending).await;
    *exec.outcome.lock() = FireOutcome::Done;
    for item in [&b, &swapped] {
        let work = timers.due(&pool, &item.prefix(), 0, 8).await.unwrap().into_iter()
            .find(|work| work.marker == *item).unwrap();
        runner.fire_work(&work, false).await.unwrap();
    }
    assert_eq!(*exec.purposes.lock(), vec![a.db().unwrap(), a.db().unwrap(), b.db().unwrap()]);
    assert!(timers.markers_of(&pool, b.subject()).await.unwrap().is_empty());
    assert_eq!(timers.markers_of(&pool, a.subject()).await.unwrap(), vec![pending]);
    assert_eq!(timers.markers_of(&pool, swapped.subject()).await.unwrap().len(), 1);
}

fn test_lease(runner: &DueRunner) -> Arc<WorkerLease> {
    Arc::new(WorkerLease {
        _director: Arc::new(Arc::clone(&runner.director).try_acquire_owned().unwrap()),
        _slot: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
    })
}

#[test]
fn split_merge_and_repeated_reviews_keep_survivors_ahead_of_new_arrivals() {
    let roots = DueBucket::roots();
    let [left, right] = roots[0].children().unwrap();
    let mut pending = VecDeque::new();
    let mut hints = BTreeMap::new();
    let held = BTreeMap::new();
    let target = roots[15].clone();
    let parent = roots[0].clone();
    let split = vec![(parent.clone(), true), (left.clone(), false), (right.clone(), false),
        (target.clone(), false), (target.clone(), false)];
    pending.push_back((target.clone(), false));
    for _ in 0..3 {
        director::review(&held, &mut pending, &mut hints, split.clone());
        assert_eq!(pending.len(), 4);
        assert_eq!(pending.front(), Some(&(target.clone(), false)));
    }
    hints.insert(left, Rotation::default());
    director::review(&held, &mut pending, &mut hints, vec![(parent.clone(), false), (target.clone(), false)]);
    assert_eq!(pending, VecDeque::from([(target, false), (parent, false)]));
    assert!(hints.is_empty());
}

#[tokio::test(start_paused = true)]
async fn saturated_idle_roots_rotate_between_runners_and_reach_the_last_root() {
    let capacity = Arc::new(Semaphore::new(1));
    let stop = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let mut observations = Vec::new();
    for _ in 0..2 {
        let exec = Arc::new(MockExecutor::default());
        let (store, mut runner) = runner(exec.clone());
        runner.budget.capacity = Arc::clone(&capacity);
        let last = DueBucket::roots().pop().unwrap();
        let marker = (1..).map(|id| DueMarker::of_db(Pool::new("p"), 0, DueKind::Maintenance, Db(Uuid::from_u128(id))))
            .find(|marker| marker.prefix() == last).unwrap();
        store.timers().arm_in_pool(&marker, "n", None).await.unwrap();
        observations.push((store, exec));
        tasks.spawn(Arc::new(runner).run(stop.clone()));
    }
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 40, async {
        while observations.iter().any(|(_, exec)| exec.purposes.lock().is_empty()) {
            assert!(observations.iter().map(|(store, _)| store.timer_notices().subscribers.lock().len()).sum::<usize>() <= 1);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.unwrap();
    stop.cancel();
    while let Some(task) = tasks.join_next().await { task.unwrap(); }
    assert_eq!(capacity.available_permits(), 1);
    assert!(observations.iter().all(|(store, _)| store.timer_notices().subscribers.lock().is_empty()));
}

#[tokio::test(start_paused = true)]
async fn cancelled_director_drains_both_slots_before_another_run_can_enter() {
    let exec = Arc::new(MockExecutor::default());
    let (store, mut runner) = runner(exec.clone());
    runner.budget.capacity = Arc::new(Semaphore::new(1));
    let runner = Arc::new(runner);
    let first = DueBucket::roots().remove(0);
    let gate = exec.gate.acquire().await.unwrap();
    for marker in (1..).map(|id| DueMarker::of_db(Pool::new("p"), 0, DueKind::Collect, Db(Uuid::from_u128(id))))
        .filter(|marker| marker.prefix() == first).take(3)
    {
        store.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    }
    let stop = CancellationToken::new();
    let task = tokio::spawn(Arc::clone(&runner).run(stop.clone()));
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
        while exec.purposes.lock().len() < 2 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    stop.cancel();
    let retry = CancellationToken::new();
    let second = tokio::spawn(Arc::clone(&runner).run(retry.clone()));
    tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
    assert_eq!(runner.budget.capacity.available_permits(), 0);
    assert_eq!(runner.director.available_permits(), 0);
    assert_eq!(exec.purposes.lock().len(), 2);
    assert!(!task.is_finished());
    retry.cancel();
    second.await.unwrap();
    drop(gate);
    task.await.unwrap();
    assert_eq!(runner.budget.capacity.available_permits(), 1);
    assert!(store.timer_notices().subscribers.lock().is_empty());
}

#[test]
fn dropping_a_subscription_only_reaps_the_last_receiver() {
    let notices = LocalTimerNotices::default();
    let pool = Pool::new("p");
    let shard = DueBucket::roots().remove(0);
    let old = notices.subscribe(&pool, &shard);
    let new = notices.subscribe(&pool, &shard);
    drop(old);
    assert_eq!(notices.subscribers.lock().len(), 1);
    drop(new);
    assert!(notices.subscribers.lock().is_empty());
}

#[test]
fn a_slow_map_read_does_not_hold_a_completed_worker_or_its_successor() {
    use rtdb_blob::{StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("due-slow-map").open_with_retirement(rtdb_effects::system::monotonic(), &StorageRoot::root()).unwrap();
    let map = ControlFamily::DueBuckets.key("p", &["map"]).unwrap();
    let qualified = opened.registers.qualify(&ObjectKey::new(map.as_str()).unwrap()).unwrap();
    let delay = BUCKET_REVIEW_EVERY * 4;
    let effects = DeterministicEffects::new(Seed(13), FaultPlan::empty().with_call_rule(CallRule {
        process: None,
        domain: "blob".into(),
        operation: Some("get_tagged".into()),
        detail: Some(qualified.to_string()),
        occurrence: Occurrence::Every,
        fault: CallFault::Delay(delay),
    })).unwrap();
    effects.block_on(async {
        let store = DueStore::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("due")));
        let (_, mut runner) = runner(Arc::new(MockExecutor::default()));
        runner.registers = store.clone();
        runner.budget.capacity = Arc::new(Semaphore::new(1));
        let stop = CancellationToken::new();
        let task = tokio::spawn(Arc::new(runner).run(stop.clone()));
        let start = Instant::now();
        for shard in DueBucket::roots().into_iter().take(3) {
            tokio::time::timeout(delay + BUCKET_REVIEW_EVERY, async {
                while !store.timer_notices().subscribers.lock().contains_key(&(Pool::new("p"), shard.clone())) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }).await.unwrap();
        }
        assert!(start.elapsed() >= delay && start.elapsed() < delay * 2);
        stop.cancel();
        task.await.unwrap();
        assert!(store.timer_notices().subscribers.lock().is_empty());
    });
}

#[tokio::test(start_paused = true)]
async fn abort_reaps_the_scanner_and_promoted_child_without_retiring_the_claim() {
    let exec = Arc::new(MockExecutor::default());
    let (store, mut runner) = runner(exec.clone());
    runner.budget.capacity = Arc::new(Semaphore::new(1));
    runner.budget.promotions = Arc::new(Semaphore::new(1));
    let runner = Arc::new(runner);
    let pool = Pool::new("p");
    let first = DueBucket::roots().remove(0);
    let marker = (1..).map(|id| DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(id))))
        .find(|marker| marker.prefix() == first).unwrap();
    let _gate = exec.gate.acquire().await.unwrap();
    store.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    let task = tokio::spawn(Arc::clone(&runner).run(CancellationToken::new()));
    tokio::time::timeout(BUCKET_REVIEW_EVERY, async {
        while exec.purposes.lock().is_empty() { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
    assert_eq!(runner.budget.promotions.available_permits(), 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let _director = tokio::time::timeout(BUCKET_REVIEW_EVERY, runner.director.acquire()).await.unwrap().unwrap();
    assert_eq!(runner.budget.capacity.available_permits(), 1);
    assert_eq!(runner.budget.promotions.available_permits(), 1);
    assert!(store.timer_notices().subscribers.lock().is_empty());
    let successors = store.timers().markers_of(&pool, &marker.db().unwrap().to_string()).await.unwrap();
    assert_eq!(successors.len(), 1);
    assert!(matches!(store.timers().invitation(&successors[0]).await.unwrap(),
        crate::due_queue::Invitation::Armed { claim: Some(_) }));
}

#[tokio::test(start_paused = true)]
async fn sixty_four_unreturned_collections_yield_scanners_to_waiting_maintenance() {
    let budget = DueBudget::default();
    let scanners = budget.capacity.clone();
    let promotions = budget.promotions.clone();
    let stop = CancellationToken::new();
    let mut tasks = JoinSet::new();
    let mut owners = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let pool = Pool::new(name);
        let exec = Arc::new(MockExecutor::default());
        exec.gate.acquire().await.unwrap().forget();
        let (store, mut due) = runner(exec.clone());
        due.pool = pool.clone();
        due.budget = budget.clone();
        for root in DueBucket::roots() {
            for (at, kind) in [(0, DueKind::Collect), (1, DueKind::Maintenance)] {
                let marker = (1..).map(|id| DueMarker::of_db(pool.clone(), at, kind, Db(Uuid::from_u128(id))))
                    .find(|marker| marker.prefix() == root).unwrap();
                store.timers().arm_in_pool(&marker, "n", None).await.unwrap();
            }
        }
        let due = Arc::new(due);
        tasks.spawn(due.clone().run(stop.clone()));
        owners.push((store, exec, due));
    }
    tokio::time::timeout(BUCKET_REVIEW_EVERY, async {
        while owners.iter().any(|(_, exec, _)| exec.fired.lock().len() != 16) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(scanners.available_permits(), 0);
    let pool = Pool::new("p");
    let target = Arc::new(MockExecutor::default());
    let (store, mut due) = runner(target.clone());
    due.budget = budget.clone();
    let first = DueBucket::roots().remove(0);
    let marker = (1..).map(|id| DueMarker::of_db(pool.clone(), 0, DueKind::Maintenance, Db(Uuid::from_u128(id))))
        .find(|marker| marker.prefix() == first).unwrap();
    store.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    tasks.spawn(Arc::new(due).run(stop.clone()));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(target.purposes.lock().is_empty());
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
        while target.purposes.lock().is_empty() || owners.iter().any(|(_, exec, _)| exec.purposes.lock().len() != 32) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.unwrap();
    assert_eq!(*target.purposes.lock(), [marker.db().unwrap()]);
    assert_eq!(promotions.available_permits(), 0);
    stop.cancel();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(scanners.available_permits(), NODE_LIMIT);
    for (store, exec, due) in owners {
        assert!(store.timer_notices().subscribers.lock().is_empty());
        assert_eq!(due.director.available_permits(), 0);
        assert_eq!(exec.fired.lock().len(), 16);
        exec.gate.add_permits(1);
    }
    while let Some(task) = tasks.join_next().await { task.unwrap(); }
    assert_eq!(promotions.available_permits(), NODE_LIMIT);
}

#[tokio::test(start_paused = true)]
async fn parked_parent_survives_rank_loss_split_and_subscription_gap() {
    let exec = Arc::new(MockExecutor::default());
    let owner = Arc::new(Owner(Mutex::new(true)));
    let config = DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap();
    let (store, mut due) = runner_with(exec.clone(), config, owner.clone());
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    let due = Arc::new(due);
    let gate = exec.gate.acquire().await.unwrap();
    let pool = Pool::new("p");
    let parent = DueBucket::roots().remove(0);
    let marker = |kind| (1..).map(|id| DueMarker::of_db(pool.clone(), 0, kind, Db(Uuid::from_u128(id))))
        .find(|marker| marker.prefix() == parent).unwrap();
    let timers = store.timers();
    timers.arm_in_pool(&marker(DueKind::Collect), "n", None).await.unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(due.clone().run(stop.clone()));
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
        while due.budget.promotions.available_permits() != 0 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    *owner.0.lock() = false;
    tokio::time::sleep(BUCKET_REVIEW_EVERY * 2).await;
    assert!(store.timer_notices().subscribers.lock().is_empty());
    assert_eq!(due.budget.capacity.available_permits(), 1);
    assert!(timers.split(&pool, &parent).await.unwrap());
    let healthy = marker(DueKind::Maintenance);
    timers.arm_in_pool(&healthy, "n", None).await.unwrap();
    *owner.0.lock() = true;
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 6, async {
        while exec.purposes.lock().len() < 2 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    assert_eq!(exec.purposes.lock()[1], healthy.db().unwrap());
    assert_eq!(exec.fired.lock().len(), 1);
    assert_eq!(due.budget.promotions.available_permits(), 0);
    stop.cancel();
    tokio::time::sleep(BUCKET_REVIEW_EVERY).await;
    assert!(!task.is_finished());
    drop(gate);
    task.await.unwrap();
    assert_eq!(due.budget.promotions.available_permits(), 1);
}

#[test]
fn sixty_four_pending_first_summaries_yield_to_later_maintenance_before_any_read_returns() {
    use rtdb_blob::{StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("due-slow-first").open_with_retirement(rtdb_effects::system::monotonic(), &StorageRoot::root()).unwrap();
    let key = ControlFamily::DueBuckets.key("p", &["summaries"]).unwrap();
    let qualified = opened.registers.qualify(&ObjectKey::new(key.as_str()).unwrap()).unwrap();
    let delay = BUCKET_REVIEW_EVERY * 8;
    let effects = DeterministicEffects::new(Seed(14), FaultPlan::empty().with_call_rule(CallRule {
        process: None,
        domain: "blob".into(),
        operation: Some("get_tagged".into()),
        detail: Some(qualified.to_string()),
        occurrence: Occurrence::Every,
        fault: CallFault::Delay(delay),
    })).unwrap();
    effects.block_on(async {
        let budget = DueBudget::default();
        let scanners = budget.capacity.clone();
        let promotions = budget.promotions.clone();
        let stop = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let mut stores = Vec::new();
        for _ in 0..4 {
            let (_, mut due) = runner(Arc::new(MockExecutor::default()));
            due.registers = DueStore::new(opened.registers.clone().faulty(effects.consultation(), ProcessIdentity::new("due")));
            due.budget = budget.clone();
            stores.push(due.registers.clone());
            tasks.spawn(Arc::new(due).run(stop.clone()));
        }
        tokio::time::timeout(delay + BUCKET_REVIEW_EVERY, async {
            while scanners.available_permits() != 0 ||
                stores.iter().any(|s| s.timer_notices().subscribers.lock().len() != 16)
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        let target = Arc::new(MockExecutor::default());
        let (healthy, mut due) = runner(target.clone());
        due.budget = budget.clone();
        let first = DueBucket::roots().remove(0);
        let marker = (1..).map(|id| DueMarker::of_db(Pool::new("p"), 0, DueKind::Maintenance, Db(Uuid::from_u128(id))))
            .find(|marker| marker.prefix() == first).unwrap();
        healthy.timers().arm_in_pool(&marker, "n", None).await.unwrap();
        tasks.spawn(Arc::new(due).run(stop.clone()));
        tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
            while target.purposes.lock().is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        assert_eq!(*target.purposes.lock(), [marker.db().unwrap()]);
        assert_eq!(promotions.available_permits(), NODE_LIMIT);
        stop.cancel();
        while let Some(task) = tasks.join_next().await { task.unwrap(); }
        assert_eq!(scanners.available_permits(), NODE_LIMIT);
        assert!(stores.iter().all(|s| s.timer_notices().subscribers.lock().is_empty()));
    });
}

#[tokio::test(start_paused = true)]
async fn losing_a_promoted_maintenance_claim_cannot_recall_an_escaped_send() {
    let (send, mut peer) = tokio::sync::mpsc::channel(1);
    let exec = Arc::new(MockExecutor { peer: Some(send), ..MockExecutor::default() });
    let (store, mut due) = runner(exec.clone());
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    let due = Arc::new(due);
    let pool = Pool::new("p");
    let first = DueBucket::roots().remove(0);
    let marker = (1..).map(|id| DueMarker::of_db(pool.clone(), 0, DueKind::Maintenance, Db(Uuid::from_u128(id))))
        .find(|marker| marker.prefix() == first).unwrap();
    let timers = store.timers();
    timers.arm_in_pool(&marker, "n", None).await.unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(due.clone().run(stop.clone()));
    tokio::time::timeout(BUCKET_REVIEW_EVERY * 3, async {
        while due.budget.promotions.available_permits() != 0 { tokio::time::sleep(Duration::from_millis(50)).await; }
    }).await.unwrap();
    assert_eq!(due.wake_permits.available_permits(), due.config.max_wake_concurrency - 1);
    stop.cancel();
    let successor = timers.markers_of(&pool, marker.subject()).await.unwrap().pop().unwrap();
    timers.clear(&successor).await.unwrap();
    tokio::time::timeout(due.config.escalation_ceiling, task).await.unwrap().unwrap();
    assert_eq!(due.wake_permits.available_permits(), due.config.max_wake_concurrency);
    assert_eq!(due.budget.promotions.available_permits(), 1);
    assert_eq!(peer.try_recv().unwrap(), marker.db().unwrap());
    assert_eq!(exec.purposes.lock().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn completed_parked_fire_keeps_its_charge_until_join() {
    let exec = Arc::new(MockExecutor::default());
    let gate = exec.gate.acquire().await.unwrap();
    let (store, mut due) = runner(exec.clone());
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    let due = Arc::new(due);
    let pool = Pool::new("p");
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::Collect, Db(Uuid::from_u128(17)));
    let timers = store.timers();
    timers.arm_in_pool(&marker, "n", None).await.unwrap();
    let (_review, ranges) = watch::channel(RangeRevisions::new());
    let grant = BucketGrant { split: false, stop: CancellationToken::new() };
    let lease = Arc::new(WorkerLease {
        _director: Arc::new(due.director.clone().try_acquire_owned().unwrap()),
        _slot: due.budget.capacity.clone().try_acquire_owned().unwrap(),
    });
    let (shard, _, child, returned) = tokio::time::timeout(BUCKET_REVIEW_EVERY * 3,
        due.clone().serve_bucket(marker.prefix(), grant, ranges, lease, Rotation::default(), None)
    ).await.unwrap();
    let parked = Parked::default();
    parked.park(shard, child.unwrap());
    drop(returned);
    assert_eq!(due.budget.capacity.available_permits(), 1);
    assert_eq!(due.director.available_permits(), 0);
    drop(gate);
    tokio::time::timeout(BUCKET_REVIEW_EVERY, async {
        while !timers.markers_of(&pool, marker.subject()).await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(due.budget.promotions.available_permits(), 0);
    parked.reap_through(std::future::ready(())).await;
    assert!(parked.children.lock().is_empty());
    assert_eq!(due.budget.promotions.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn joined_promotion_goes_to_the_older_waiter_even_when_a_foreground_is_pending() {
    let (_, mut due) = runner(Arc::new(MockExecutor::default()));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    let charge = Arc::new(due.budget.promotions.clone().try_acquire_owned().unwrap());
    let mut task = JoinSet::new();
    let held = charge.clone();
    task.spawn(async move { drop(held); });
    let mut standby = Some(Standby { key: "prior".into(), _charge: charge, task });
    let mut older = Box::pin(due.budget.promotions.clone().acquire_owned());
    assert!(futures::poll!(&mut older).is_pending());
    let mut foreground = Box::pin(due.promotion_after_join(&mut standby));
    let first = tokio::select! {
        biased;
        _ = &mut foreground => panic!("a joined charge bypassed an older acquire"),
        result = &mut older => result.unwrap(),
    };
    assert!(futures::poll!(&mut foreground).is_pending());
    drop(first);
    drop(foreground.await);
    assert!(standby.is_none());
    assert_eq!(due.budget.promotions.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_standby_that_hangs_holds_a_second_slow_act_for_one_ceiling_only() {
    let (_, mut due) = runner(Arc::new(MockExecutor::default()));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    let charge = Arc::new(due.budget.promotions.clone().try_acquire_owned().unwrap());
    let mut task = JoinSet::new();
    task.spawn(std::future::pending::<()>());
    let mut standby = Some(Standby { key: "hangs".into(), _charge: charge, task });
    let began = tokio::time::Instant::now();
    assert!(due.promotion_within(&mut standby).await.is_none());
    assert!(began.elapsed() < due.config.escalation_ceiling * 2);
    assert!(standby.is_some(), "the hung act keeps its place, and its own limit ends it");
}

#[tokio::test(start_paused = true)]
async fn an_act_without_a_free_wake_goes_back_after_one_ceiling() {
    let exec = Arc::new(MockExecutor::default());
    let (_, due) = runner(Arc::clone(&exec));
    let _all = due.wake_permits.acquire_many(due.config.max_wake_concurrency as u32).await.unwrap();
    let began = tokio::time::Instant::now();
    let outcome = due.fire_purpose(Db(Uuid::from_u128(92)), &DuePurpose::FinishErase).await.unwrap();
    assert_eq!(outcome, FireOutcome::NotYet);
    assert!(began.elapsed() < due.config.escalation_ceiling * 2);
    assert!(exec.purposes.lock().is_empty());
}

#[test]
fn interrupted_acquisition_gets_a_longer_turn_but_revocation_does_not_wait_for_the_page() {
    use rtdb_blob::{StorageRoot, key::ObjectKey, memory::MemoryBlobStore};
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    let (opened, _) = MemoryBlobStore::new("due-slow-return").open_with_retirement(rtdb_effects::system::monotonic(), &StorageRoot::root()).unwrap();
    let key = ControlFamily::DueBuckets.key("p", &["summaries"]).unwrap();
    let qualified = opened.registers.qualify(&ObjectKey::new(key.as_str()).unwrap()).unwrap();
    let effects = DeterministicEffects::new(Seed(15), FaultPlan::empty().with_call_rule(CallRule {
        process: None,
        domain: "blob".into(),
        operation: Some("get_tagged".into()),
        detail: Some(qualified.to_string()),
        occurrence: Occurrence::Every,
        fault: CallFault::Delay(BUCKET_REVIEW_EVERY + Duration::from_secs(1)),
    })).unwrap();
    effects.block_on(async {
        let (_, mut due) = runner(Arc::new(MockExecutor::default()));
        due.registers = DueStore::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("due")));
        due.budget.capacity = Arc::new(Semaphore::new(1));
        let due = Arc::new(due);
        let (_review, ranges) = watch::channel(RangeRevisions::new());
        let start = |rotation, stop| {
            let lease = Arc::new(WorkerLease {
                _director: Arc::new(due.director.clone().try_acquire_owned().unwrap()),
                _slot: due.budget.capacity.clone().try_acquire_owned().unwrap(),
            });
            due.clone().serve_bucket(DueBucket::roots().remove(0), BucketGrant { split: false, stop },
                ranges.clone(), lease, rotation, None)
        };
        let (_, first, _, held) = start(Rotation::default(), CancellationToken::new()).await;
        assert_eq!(first.extra_intervals, 1);
        assert_eq!(due.budget.capacity.available_permits(), 0);
        drop(held);
        let (_, second, _, held) = start(first, CancellationToken::new()).await;
        assert_eq!(second.extra_intervals, 0);
        drop(held);
        let stop = CancellationToken::new();
        let task = tokio::spawn(start(second, stop.clone()));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(due.registers.timer_notices().subscribers.lock().len(), 1);
        stop.cancel();
        let (_, cancelled, _, held) = tokio::time::timeout(Duration::from_secs(1), task).await.unwrap().unwrap();
        assert_eq!(cancelled.extra_intervals, 0);
        assert!(due.registers.timer_notices().subscribers.lock().is_empty());
        drop(held);
        assert_eq!(due.budget.capacity.available_permits(), 1);
    });
}

#[tokio::test(start_paused = true)]
async fn first_saturation_survives_release_but_never_shortens_the_listing_budget() {
    let (_, mut due) = runner(Arc::new(MockExecutor::default()));
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    due.budget.saturation = Arc::new(Notify::new());
    let first = due.budget.capacity.try_acquire().unwrap();
    let mut pressure = Box::pin(due.pressure(1));
    assert!(futures::poll!(&mut pressure).is_pending());
    drop(first);
    tokio::time::sleep(BUCKET_REVIEW_EVERY).await;
    assert!(futures::poll!(&mut pressure).is_pending());
    tokio::time::sleep(BUCKET_REVIEW_EVERY).await;
    assert!(futures::poll!(&mut pressure).is_ready());
}

#[tokio::test(start_paused = true)]
async fn a_short_delivery_burst_reaches_only_registered_scanners_even_between_samples() {
    let (_, mut due) = runner(Arc::new(MockExecutor::default()));
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    due.budget.saturation = Arc::new(Notify::new());
    for pool in [&due.budget.capacity, &due.budget.promotions] {
        let mut waiting = Box::pin(due.pressure(0));
        let mut cancelled = Box::pin(due.pressure(0));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert!(futures::poll!(&mut cancelled).is_pending());
        tokio::time::sleep(BUCKET_REVIEW_EVERY).await;
        assert!(futures::poll!(&mut waiting).is_pending());
        let last = pool.try_acquire().unwrap();
        due.observe_delivery(pool);
        drop(last);
        drop(cancelled);
        assert!(futures::poll!(&mut waiting).is_ready());
    }
}

#[tokio::test(start_paused = true)]
async fn promotion_burst_during_initial_scan_is_retained_for_every_waiter() {
    let (_, mut due) = runner(Arc::new(MockExecutor::default()));
    due.budget.capacity = Arc::new(Semaphore::new(1));
    due.budget.promotions = Arc::new(Semaphore::new(1));
    due.budget.saturation = Arc::new(Notify::new());
    let mut scans: Vec<_> = (0..NODE_LIMIT).map(|_| Box::pin(due.pressure(1))).collect();
    for scan in &mut scans { assert!(futures::poll!(scan).is_pending()); }
    drop(due.promotion_after_join(&mut None).await);
    assert_eq!(due.budget.promotions.available_permits(), 1);
    for scan in &mut scans { assert!(futures::poll!(scan).is_pending()); }
    tokio::time::sleep(BUCKET_REVIEW_EVERY).await;
    tokio::time::timeout(Duration::from_secs(1), futures::future::join_all(scans)).await.unwrap();
}

/// Control 11 of `RTDB.Erase.MovedCopies`: a process wrote the due here and stopped before it read the route again.
#[tokio::test]
async fn a_due_left_in_a_pool_without_its_database_goes_to_the_pool_that_holds_it() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (cell, here, there) = (Cell::new("cell"), Pool::new("p"), Pool::new("there"));
    let db = Db(Uuid::from_u128(1));
    let timers = registers.timers();
    registers.control_records().publish_unnamed_route(&cell, &there, db).await.unwrap();
    let left = DueMarker::of_db(here.clone(), 20, DueKind::Erasure, db);
    timers.arm_in_pool(&left, "stopped", None).await.unwrap();
    let work = timers.due(&here, &left.prefix(), 20, 8).await.unwrap().into_iter().find(|work| work.marker == left).unwrap();

    // While the move is not settled the due waits, and nothing of it is lost.
    *exec.move_fenced.lock() = true;
    runner.fire_work(&work, false).await.unwrap();
    let [waiting] = timers.markers_of(&here, left.subject()).await.unwrap().try_into().unwrap();
    assert!(timers.markers_of(&there, left.subject()).await.unwrap().is_empty());

    *exec.elsewhere.lock() = Some(there.clone());
    let work = timers.due(&here, &waiting.prefix(), Millis::MAX, 8).await.unwrap().into_iter()
        .find(|work| work.marker == waiting).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    assert!(timers.markers_of(&here, left.subject()).await.unwrap().is_empty());
    assert_eq!(timers.markers_of(&there, left.subject()).await.unwrap(), [DueMarker::of_db(there, 20, DueKind::Erasure, db)]);
    assert!(exec.purposes.lock().is_empty(), "the pool that does not hold the database runs nothing for it");
}

/// A provider leaf that takes no write into one pool's queue.
struct RefusedQueue { inner: Arc<dyn rtdb_blob::BlobStore>, queue: &'static str }

impl RefusedQueue {
    fn admit(&self, key: &rtdb_blob::ObjectKey) -> rtdb_blob::Result<()> {
        if key.to_string().contains(self.queue) {
            return Err(rtdb_blob::Error::Remote { key: key.to_string(), message: "refused".into() });
        }
        Ok(())
    }
}

#[async_trait]
impl rtdb_blob::BlobStore for RefusedQueue {
    fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &rtdb_blob::ObjectKey, bytes: bytes::Bytes) -> rtdb_blob::Result<rtdb_blob::CreateOutcome> {
        self.admit(key)?;
        self.inner.create(key, bytes).await
    }
    async fn replace(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_blob::Result<rtdb_blob::ReplaceOutcome> {
        self.admit(key)?;
        self.inner.replace(key, tag, bytes).await
    }
    async fn delete_tagged(&self, key: &rtdb_blob::ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_blob::Result<rtdb_blob::DeleteOutcome> {
        self.inner.delete_tagged(key, tag).await
    }
    async fn read(&self, key: &rtdb_blob::ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::Result<bytes::Bytes> {
        self.inner.read(key, range, ctx).await
    }
    async fn head(&self, key: &rtdb_blob::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &rtdb_blob::ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_blob::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> {
        self.inner.get_tagged(key, ctx).await
    }
    async fn list_page(
        &self, prefix: Option<&rtdb_blob::ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::Result<rtdb_blob::ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &rtdb_blob::ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_blob::Result<rtdb_blob::UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

/// The pool of the database does not take the due. An erase has alerts of its own, but only from its runs, and this one
/// has none. So it fails, waits longer each time, and is told after an hour. The control is the same kind that fails here.
#[tokio::test]
async fn a_due_that_its_databases_pool_refuses_fails_and_is_told_whatever_its_kind() {
    let hour = FAILING_AFTER;
    for (kind, refused, tells) in [
        (DueKind::Erasure, true, true), (DueKind::AfterErase, true, true), (DueKind::Collect, true, true), (DueKind::Erasure, false, false),
    ] {
        let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("refused-queue")
            .open_decorated(rtdb_effects::system::monotonic(), &rtdb_blob::StorageRoot::root(), |inner| Arc::new(RefusedQueue { inner, queue: "due/there/" })).unwrap();
        let registers = DueStore::new(opened.registers);
        let (cell, here, there, db) = (Cell::new("cell"), Pool::new("p"), Pool::new("there"), Db(Uuid::from_u128(1)));
        registers.control_records().publish_unnamed_route(&cell, &there, db).await.unwrap();
        let exec = Arc::new(MockExecutor::default());
        if refused { *exec.elsewhere.lock() = Some(there.clone()); }
        *exec.outcome.lock() = FireOutcome::Failed { error: "outage".into() };
        let wall = Arc::new(SetWall(std::sync::atomic::AtomicI64::new(0)));
        let runner = DueRunner::new(DueRunnerParts {
            budget: Default::default(),
            cell, pool: here.clone(), node: NodeId::new("n"), registers: registers.clone(),
            monotonic: rtdb_effects::system::monotonic(), wall: wall.clone(),
            config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
            executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
        });
        let after = rtdb_attachment::due::AfterErase::router_retirement(db.0, 0x2a);
        let (mut marker, body) = match kind {
            DueKind::AfterErase => (DueMarker::after_erase(here.clone(), db, &after), Some(serde_json::to_string(&after).unwrap())),
            _ => (DueMarker::of_db(here.clone(), 0, kind, db), None),
        };
        registers.timers().arm_in_pool(&marker, "n", body.as_deref()).await.unwrap();
        let start = 10 * hour;
        for (step, at) in [start, start + 1, start + 2, start + 3, start + 4, start + hour].into_iter().enumerate() {
            wall.0.store(at, Ordering::SeqCst);
            marker = fired_once(&registers, &runner, &marker).await;
            assert_eq!(counted(&runner), step as u64 + 1, "{kind:?}: each refusal is a failure");
        }
        let overdue = runner.failures().totals().find(|(name, phase, _)| (*name, *phase) == (kind.as_str(), "overdue")).unwrap().2;
        assert_eq!(overdue, u64::from(tells), "{kind:?}");
        assert!(registers.timers().markers_of(&there, marker.subject()).await.unwrap().is_empty());
        assert_eq!(exec.purposes.lock().is_empty(), refused, "a pool runs nothing for a database that it does not hold");
    }
}

/// The route brought the database back while the due was handed over, so it stays.
#[tokio::test]
async fn a_due_whose_database_came_back_stays() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (cell, here) = (Cell::new("cell"), Pool::new("p"));
    let db = Db(Uuid::from_u128(1));
    let timers = registers.timers();
    registers.control_records().publish_unnamed_route(&cell, &here, db).await.unwrap();
    let due = DueMarker::of_db(here.clone(), 20, DueKind::Collect, db);
    timers.arm_in_pool(&due, "n", None).await.unwrap();
    let work = timers.due(&here, &due.prefix(), 20, 8).await.unwrap().into_iter().find(|work| work.marker == due).unwrap();
    *exec.elsewhere.lock() = Some(Pool::new("there"));
    runner.fire_work(&work, false).await.unwrap();
    assert_eq!(timers.markers_of(&here, due.subject()).await.unwrap().len(), 1);
    assert!(exec.purposes.lock().is_empty());
}

#[test]
fn the_head_decides_where_a_due_runs_and_the_route_must_follow_it() {
    let (there, other) = (Pool::new("there"), Pool::new("other"));
    assert_eq!(DuePlace::away(there.clone(), Some(&there)), DuePlace::Elsewhere(there.clone()));
    assert_eq!(DuePlace::away(there.clone(), None), DuePlace::Elsewhere(there.clone()), "a database without a route is where its head is");
    assert_eq!(DuePlace::away(there, Some(&other)), DuePlace::Held);
}

/// The keepers confirm two hours, and the deadline is at one. A suspended database makes its due wait, and is told apart.
#[tokio::test]
async fn a_row_due_that_did_not_fire_is_as_late_as_the_time_that_the_keepers_confirmed() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (pool, db, timers) = (Pool::new("p"), Db(Uuid::from_u128(79)), registers.timers());
    let row = hold_timer(3_600_000_000, 80);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    assert_eq!(runner.row_dues().late, None, "nothing is late before the keepers confirmed a time");

    *exec.head.lock() = HeadFireState::Suspended;
    let left = fired_once(&registers, &runner, &marker).await;
    assert!(left.at > marker.at, "the queue holds the due under a later time");
    let hour = 3_600_000..3_660_000;
    let late = runner.row_dues().late.unwrap();
    assert!(hour.contains(&late.oldest_waiting_age_millis) && late.oldest_age_millis == 0, "{late:?}");

    *exec.head.lock() = HeadFireState::Cold;
    *exec.unplaced.lock() = true;
    let left = fired_once(&registers, &runner, &left).await;
    let late = runner.row_dues().late.unwrap();
    assert!(hour.contains(&late.oldest_age_millis) && late.oldest_waiting_age_millis == 0, "{late:?}");

    *exec.unplaced.lock() = false;
    let work = timers.due(&pool, &left.prefix(), Millis::MAX, 64).await.unwrap().into_iter().find(|work| work.marker == left).unwrap();
    runner.fire_work(&work, false).await.unwrap();
    assert_eq!(runner.row_dues().late, Some(late::LateRowDues::default()), "it fired");
}

/// The first runner stands for the node before its restart, and the second one shares nothing with it but the queue.
#[tokio::test]
async fn a_worker_that_takes_a_shard_over_counts_a_failed_row_due_from_the_time_it_was_armed_for() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, before) = runner(exec.clone());
    let (pool, db) = (Pool::new("p"), Db(Uuid::from_u128(82)));
    let row = hold_timer(3_600_000_000, 83);
    row_deadlines::arm_timer(&registers, &Cell::new("cell"), &pool, db, &row, "n").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &row);
    let restarted = || DueRunner::new(DueRunnerParts {
        budget: Default::default(),
        cell: Cell::new("cell"), pool: Pool::new("p"), node: NodeId::new("n"),
        monotonic: rtdb_effects::system::monotonic(), wall: rtdb_effects::system::wall(),
        config: DueRunnerConfig::standard(rtdb_log::ClockBounds::DEFAULT).unwrap(),
        registers: registers.clone(), executor: exec.clone(), ownership: Arc::new(Owner(Mutex::new(true))), claims: Arc::default(),
    });
    let hour = 3_600_000..3_660_000;

    *exec.head.lock() = HeadFireState::Suspended;
    let left = fired_once(&registers, &before, &marker).await;
    assert!(left.at > marker.at, "the queue holds the due under a later time");
    let after = restarted();
    after.learn_deadlines(&left.prefix(), std::slice::from_ref(&left)).await;
    let late = after.row_dues().late.unwrap();
    assert!(hour.contains(&late.oldest_waiting_age_millis) && late.oldest_age_millis == 0, "it waits: {late:?}");

    *exec.head.lock() = HeadFireState::Cold;
    *exec.unplaced.lock() = true;
    let left = fired_once(&registers, &before, &left).await;
    let after = restarted();
    after.learn_deadlines(&left.prefix(), std::slice::from_ref(&left)).await;
    let late = after.row_dues().late.unwrap();
    assert!(hour.contains(&late.oldest_age_millis) && late.oldest_waiting_age_millis == 0, "it failed: {late:?}");

    *exec.unplaced.lock() = false;
    let work = registers.timers().due(&pool, &left.prefix(), Millis::MAX, 64).await.unwrap().into_iter().find(|work| work.marker == left).unwrap();
    after.fire_work(&work, false).await.unwrap();
    assert_eq!(after.row_dues().late, Some(late::LateRowDues::default()), "it fired");
}

#[test]
fn a_shard_counts_as_idle_while_nothing_works_on_it_and_its_first_row_due_counts_as_late() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
    let monotonic = Arc::clone(det.effects().monotonic());
    det.block_on(async {
        let watch = late::RowDueWatch::new(Arc::clone(&monotonic));
        let shard = DueMarker::of_db(Pool::new("p"), 1, DueKind::Collect, Db(Uuid::from_u128(1))).prefix();
        watch.listed([&shard].into_iter());
        monotonic.sleep(Duration::from_secs(60)).await;
        watch.listed([&shard].into_iter());
        assert_eq!(watch.reading(0, |_| true).idle_millis, 60_000);
        assert_eq!(watch.reading(0, |_| false).idle_millis, 0, "another node owns it");
        watch.serves(&shard, true);
        watch.first(&shard, Some(1_000));
        assert!(watch.asks() && !watch.asks());
        watch.confirm(5_000_000);
        monotonic.sleep(Duration::from_secs(10)).await;
        let reading = watch.reading(0, |_| true);
        assert_eq!(reading.idle_millis, 10_000, "the shards were not listed since");
        assert_eq!(reading.late.unwrap().oldest_age_millis, 9_000, "half of the time that this node counted");
    });
}

/// A claim gives a row expiry a new id, and a move fence holds it before any claim.
#[tokio::test]
async fn a_row_expiry_that_a_pool_move_holds_counts_once_and_as_waiting() {
    let exec = Arc::new(MockExecutor::default());
    let (registers, runner) = runner(exec.clone());
    let (pool, db) = (Pool::new("p"), Db(Uuid::from_u128(81)));
    let marker = DueMarker::of_db(pool.clone(), 3_600_000, DueKind::RowExpiry, db);
    registers.timers().arm_in_pool(&marker, "n", None).await.unwrap();
    *exec.unplaced.lock() = true;
    let left = fired_once(&registers, &runner, &marker).await;
    assert!(runner.row_dues().late.unwrap().oldest_age_millis >= 3_600_000);
    *exec.unplaced.lock() = false;
    *exec.move_fenced.lock() = true;
    fired_once(&registers, &runner, &left).await;
    let late = runner.row_dues().late.unwrap();
    assert!(late.oldest_waiting_age_millis >= 3_600_000 && late.oldest_age_millis == 0, "{late:?}");
}

#[tokio::test]
async fn saturation_and_permits_are_local_to_one_node() {
    let a = DueBudget::default();
    let same = a.clone();
    let b = DueBudget::default();
    for (pool, shared, other) in [
        (&a.capacity, &same.capacity, &b.capacity),
        (&a.directory_reads, &same.directory_reads, &b.directory_reads),
        (&a.promotions, &same.promotions, &b.promotions),
    ] {
        let _held = pool.try_acquire_many(NODE_LIMIT as u32).unwrap();
        assert!(shared.try_acquire().is_err());
        assert_eq!(other.available_permits(), NODE_LIMIT);
    }
    a.saturation.notify_one();
    assert!(futures::FutureExt::now_or_never(b.saturation.notified()).is_none());
    assert!(futures::FutureExt::now_or_never(same.saturation.notified()).is_some());
}
