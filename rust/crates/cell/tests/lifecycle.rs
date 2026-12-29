#![recursion_limit = "256"]

//! Gate tests over the cell fixture (`LifecycleActs`, `Seats`, `NodeHeads`, `PoolHeads`, `DueRunner`)
//! over the logs of its pools on in-process keepers.

#[allow(dead_code)]
mod support;

use rtdb_storage_encoding::coord::HOME_OWNER;
use support::cell::*;

use rtdb_history::attachment::due::DuePurpose;
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, CallerScope, DropScope, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer,
    LifecycleRequest,
};
use rtdb_cell::seat::SeatKind;
use rtdb_cell_registers::standing::{ReceiptKey, Standing};
use rtdb_cell_registers::records::{DropRecord, HistoryPolicy, NameRecord, QuarantineEvidenceRecord, RouteGeneration};
use rtdb_cell_membership::routing::{MembershipRouter as Edge, Next as EdgeNext, RouteControl as Control};

/// All that an act on a database could change.
fn state_of(observed: &Observed) -> (u64, LogPlace, Standing) { (observed.version(), observed.log.clone(), observed.standing.clone()) }

/// The writer of `db` that `node` seated last met a fault in its log.
async fn fault(registers: &DueStore, node: &Node, db: Db) -> QuarantineEvidenceRecord {
    let incident = QuarantineEvidenceRecord {
        database: db, writer_epoch: node.observed(registers, db).await.writer_epoch(), fault: rtdb_log::errors::LOG_CORRUPTED.name.to_owned(),
    };
    node.acts.heads().record_incident(&incident).await.expect("quarantine");
    assert!(node.observed(registers, db).await.standing.is_quarantined());
    incident
}

async fn created(registers: &DueStore, node: &Node, name: &str) -> Db {
    node.create(registers, name, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.expect("create")
}

// -------------------------------------------------------------------------------------------------
// Gate 1: one winning seat

#[tokio::test]
async fn two_wakes_over_one_standing_seat_one_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let logs = SharedLogs::default();
    let x = logs.node(&registers, &storage, &[p.clone()], "x", 1);
    let (y, rival) = logs.raced_node(&registers, &storage, &p, "y", 2);
    let db = created(&registers, &x, "n").await;

    let before = x.parked(&registers, db).await.version();
    let first = Arc::clone(&x.acts);
    rival.comes_first(async move {
        assert_eq!(first.wake(db, rtdb_cell::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.expect("x wakes"), Outcome::Writing { db });
    });
    assert_eq!(y.wake(db).await.expect("y wakes"), Outcome::Redirect { writer: key(1) });
    let current = x.observed(&registers, db).await;
    assert_eq!(current.writer().map(|writer| writer.key), Some(key(1)));
    assert_eq!(current.version(), before + 1, "exactly one seat was written");
    assert!(x.seats.held(db).is_some());
    assert!(y.seats.held(db).is_none());
}

#[tokio::test]
async fn a_cell_that_its_write_fence_refuses_takes_no_log_over() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let node = SharedLogs::default().node(&registers, &storage, &[pool("p")], "x", 1);
    let db = created(&registers, &node, "n").await;
    let parked = node.parked(&registers, db).await;

    storage.fence.close();
    assert_eq!(node.wake(db).await.unwrap_err().code, rtdb_log::StorageRefusal::Fenced.anomaly().code);
    assert_eq!(state_of(&node.observed(&registers, db).await), state_of(&parked));
    assert!(node.seats.held(db).is_none());
}

// -------------------------------------------------------------------------------------------------
// Gate 2: a pool move gives the parked log to the other pool

struct MoveDispatch {
    source: Arc<LifecycleActs>,
    destination: Arc<LifecycleActs>,
    records: ControlRecords,
    source_log: ScopedLog,
    /// What the source showed once it had prepared the move.
    parked: Mutex<Option<Observed>>,
}

#[async_trait::async_trait]
impl ActDispatcher for MoveDispatch {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
        let acts = if pool == self.source.pool() { &self.source } else { &self.destination };
        let prepared = match &act {
            LifecycleAct::MovePool { db, .. } => Some(*db),
            _ => None,
        };
        let result = acts.act(act).await?;
        if let Some(db) = prepared {
            *self.parked.lock() = Observed::read(&self.records, self.source.cell(), &self.source_log, db).await?;
        }
        Ok(result)
    }

    async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}");
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

async fn run_move(
    registers: &DueStore, source: &Node, destination: &Node, name: DatabaseName, db: Db,
) -> Result<(LifecycleOutcome, Observed)> {
    let records = registers.control_records();
    for pool in [source.acts.pool(), destination.acts.pool()] {
        records.bind_pool_domain(pool, &rtdb_identity_records::issuer_records::StorageBinding::in_memory("one")).await?;
    }
    let dispatch = Arc::new(MoveDispatch {
        source: source.acts.clone(), destination: destination.acts.clone(), records: records.clone(),
        source_log: source.log.clone(), parked: Mutex::new(None),
    });
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), source.acts.cell().clone(), records, HistoryPolicy::default(), 30_000,
        dispatch.clone(), rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: "operator".into() };
    let key = ReceiptKey { issued_at_millis: 1, principal: caller.principal().into(), key: "move".into() };
    let outcome = desk.admit(&caller, &key, 1, LifecycleRequest::MovePool {
        name: Some(name), db, from_pool: source.acts.pool().clone(), to_pool: destination.acts.pool().clone(),
        route_generation: RouteGeneration::FIRST,
    }).await?;
    let parked = dispatch.parked.lock().take().expect("expected the prepared source");
    Ok((outcome, parked))
}

#[tokio::test]
async fn a_pool_move_rehomes_the_same_parked_log() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let (a, b) = (pool("a"), pool("b"));
    let logs = SharedLogs::default();
    let x = logs.node(&registers, &storage, &[a.clone(), b.clone()], "x", 1);
    let y = logs.node(&registers, &storage, &[b.clone(), a.clone()], "y", 2);
    let name = DatabaseName::parse("n").unwrap();
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let (outcome, parked) = run_move(&registers, &x, &y, name, db).await.expect("move");
    assert!(matches!(
        outcome,
        LifecycleOutcome::PoolMoved { database, to_pool, route_generation: RouteGeneration(2), .. } if database == db && to_pool == b
    ));

    let adopted = y.observed(&registers, db).await;
    assert!(adopted.is_parked() && parked.is_parked());
    assert_eq!(adopted.position(&y.log).await.unwrap(), parked.position(&x.log).await.unwrap());
    assert!(adopted.version() > parked.version());
    assert!(x.observed(&registers, db).await.left(), "one pool has the log");
    assert!(matches!(
        registers.control_records().name(&a, "n").await.expect("name").map(|n| n.value),
        Some(NameRecord::Moved { pool, .. }) if pool == b
    ));
    assert_eq!(
        registers.control_records().name(&b, "n").await.expect("name").and_then(|n| n.value.serving()),
        Some(db)
    );
    assert_eq!(x.wake(db).await.expect("wake in A"), Outcome::Elsewhere { pool: b.clone() });
    assert_eq!(y.wake(db).await.expect("wake in B"), Outcome::Writing { db });
}

/// Two pools with one node each, and a parked database `n` in the first whose move to the second the route admits.
struct AdmittedMove {
    registers: DueStore,
    x: Node,
    y: Node,
    a: Pool,
    b: Pool,
    db: Db,
    order: rtdb_cell_registers::records::Relocation,
    authority: rtdb_cell_registers::records::MoveAuthority,
}

impl AdmittedMove {
    async fn new() -> Self {
        let registers = registers();
        let storage = Arc::new(FakeStorage::new(&registers));
        let (a, b) = (pool("a"), pool("b"));
        let logs = SharedLogs::default();
        let x = logs.node(&registers, &storage, &[a.clone(), b.clone()], "x", 1);
        let y = logs.node(&registers, &storage, &[b.clone(), a.clone()], "y", 2);
        let db = created(&registers, &x, "n").await;
        let (order, authority) = admit_move(&registers, x.acts.cell(), &a, &b, db, 1).await;
        Self { registers, x, y, a, b, db, order, authority }
    }

    async fn fence(&self) -> Result<LifecycleOutcome> {
        self.x.acts.act(LifecycleAct::MovePool { db: self.db, to_pool: self.b.clone(), authority: self.authority.clone() }).await
    }

    async fn adopt(&self) -> Result<LifecycleOutcome> {
        self.y.acts.act(LifecycleAct::Adopt {
            name: Some(DatabaseName::parse("n").unwrap()), db: self.db, from_pool: self.a.clone(), authority: self.authority.clone(),
        }).await
    }

    async fn refuse(&self) -> Result<LifecycleOutcome> {
        self.x.acts.act(LifecycleAct::RefuseMove { db: self.db, to_pool: self.b.clone(), authority: self.authority.clone() }).await
    }

    async fn abort(&self) {
        self.registers.control_records().abort_admitted_move(self.x.acts.cell(), self.db, &self.a, &self.order).await.unwrap();
    }

    async fn quarantine(&self) { fault(&self.registers, &self.x, self.db).await; }

    /// The operator accepts the disputed history.
    async fn clear(&self) {
        let (expected_version, _, standing) = self.x.acts.heads().read_standing(self.db).await.unwrap();
        let next_standing = standing.step(rtdb_cell_registers::standing::StandingEvent::ClearQuarantine).unwrap();
        self.x.acts.heads().apply_seal(self.db, rtdb_cell::lifecycle::acts::SealOp::CommitStanding { expected_version, next_standing }).await.unwrap();
    }
}

async fn admit_move(
    registers: &DueStore, cell: &rtdb_store::register::Cell, from: &Pool, to: &Pool, db: Db, order: u128,
) -> (rtdb_cell_registers::records::Relocation, rtdb_cell_registers::records::MoveAuthority) {
    use rtdb_cell_registers::records::{MoveAdmission, MoveAuthority, MoveReservation, Relocation};
    let records = registers.control_records();
    let generation = records.read_route(cell, db).await.unwrap().unwrap().value.generation;
    let order = Relocation::Balance(uuid::Uuid::from_u128(order));
    let MoveReservation::Selected(admission) = records.reserve_route_move(
        cell, from, to, db, generation, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected an admitted move") };
    (order, MoveAuthority::Route(admission))
}

/// Desk A judges the quarantined source, the operator clears the quarantine, and desk B sends the same move again before A
/// releases the route. B finds the refusal in the standing, so the route and the log stay in one pool. A later move is free.
#[tokio::test]
async fn a_refused_move_is_never_made_after_its_quarantine_is_cleared() {
    let m = AdmittedMove::new().await;
    m.quarantine().await;
    let refused = m.refuse().await.unwrap();
    assert!(matches!(&refused, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_registers::errors::MOVE_CONFLICT.name));
    m.clear().await;

    let before = state_of(&m.x.observed(&m.registers, m.db).await);
    assert_eq!(m.fence().await.unwrap_err().code, rtdb_cell_registers::errors::MOVE_CONFLICT);
    assert!(m.adopt().await.is_err());
    assert_eq!(state_of(&m.x.observed(&m.registers, m.db).await), before);
    assert_eq!(m.refuse().await.unwrap(), refused, "a retry of either desk gets the same refusal");
    m.abort().await;
    assert!(m.refuse().await.is_err(), "a late refusal cannot touch a standing whose route left the move");

    let (_, authority) = admit_move(&m.registers, m.x.acts.cell(), &m.a, &m.b, m.db, 2).await;
    let next = AdmittedMove { authority, ..m };
    next.fence().await.unwrap();
    next.adopt().await.unwrap();
    assert!(next.x.observed(&next.registers, next.db).await.left() && next.y.observed(&next.registers, next.db).await.is_parked());
}

/// The other orders of the same race: the clearance or the adoption comes before the refusal. The move then stands, and the desk
/// must not release its route.
#[tokio::test]
async fn a_move_that_can_still_be_made_is_not_refused() {
    let cleared = AdmittedMove::new().await;
    cleared.quarantine().await;
    cleared.clear().await;
    assert!(cleared.refuse().await.is_err());
    cleared.fence().await.unwrap();
    let closes = || async { cleared.registers.control_records().retire_route_pool(cleared.x.acts.cell(), &cleared.b).await };
    assert_eq!(closes().await.unwrap_err().code, rtdb_cell_registers::errors::POOL_NOT_EMPTY);
    cleared.adopt().await.unwrap();
    assert!(cleared.refuse().await.is_err());
    assert_eq!(closes().await.unwrap_err().code, rtdb_cell_registers::errors::POOL_NOT_EMPTY, "the log is in this pool");
}

/// The destination never answers. The source takes the fenced database back and writes again, a late fence and a late adoption find
/// the refusal, and a new move is free. Unrun.
#[tokio::test]
async fn a_fenced_source_takes_its_database_back() {
    let m = AdmittedMove::new().await;
    m.fence().await.unwrap();
    assert!(!matches!(m.x.wake(m.db).await, Ok(Outcome::Writing { .. })), "nobody serves a fenced database");
    let refused = m.refuse().await.unwrap();
    assert!(matches!(&refused, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_registers::errors::MOVE_CONFLICT.name));
    assert_eq!(m.fence().await.unwrap_err().code, rtdb_cell_registers::errors::MOVE_CONFLICT);
    assert!(m.adopt().await.is_err());
    assert_eq!(m.refuse().await.unwrap(), refused, "a retry hears the same");
    m.abort().await;
    assert_eq!(m.x.wake(m.db).await.unwrap(), Outcome::Writing { db: m.db });

    let (_, authority) = admit_move(&m.registers, m.x.acts.cell(), &m.a, &m.b, m.db, 2).await;
    let next = AdmittedMove { authority, ..m };
    next.fence().await.unwrap();
    next.adopt().await.unwrap();
    assert!(next.refuse().await.is_err(), "the destination has it");
}

/// Where the control process of a [`StoppedMove`] stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    BeforeAdoption,
    BeforeReceipt,
    BeforeMark,
    Never,
}

struct StoppingDispatch {
    source: Arc<LifecycleActs>,
    destination: Arc<LifecycleActs>,
    stop: Mutex<Stop>,
}

#[async_trait::async_trait]
impl ActDispatcher for StoppingDispatch {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleOutcome> {
        let stop = *self.stop.lock();
        // Two processes under one `join!` then take turns at every act.
        tokio::task::yield_now().await;
        let stopped = || Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "the control process stopped"));
        if matches!((stop, &act), (Stop::BeforeAdoption, LifecycleAct::Adopt { .. }) | (Stop::BeforeMark, LifecycleAct::MarkMoved { .. })) {
            return stopped();
        }
        let adoption = matches!(&act, LifecycleAct::Adopt { .. });
        let acts = if pool == self.source.pool() { &self.source } else { &self.destination };
        let outcome = acts.act(act).await?;
        tokio::task::yield_now().await;
        if stop == Stop::BeforeReceipt && adoption { return stopped(); }
        Ok(outcome)
    }

    async fn read(&self, _: &Pool, read: LifecycleRead, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}");
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

/// A move of `n` from `a` to `b` whose control process stopped, and the recovery page found it.
struct StoppedMove {
    registers: DueStore,
    x: Node,
    y: Node,
    a: Pool,
    b: Pool,
    db: Db,
    desk: LifecycleDesk,
    dispatch: Arc<StoppingDispatch>,
    caller: CallerScope,
    key: ReceiptKey,
    request: LifecycleRequest,
    found: rtdb_cell_registers::records::UnfinishedMove,
}

impl StoppedMove {
    async fn new(stop: Stop) -> Self {
        let registers = registers();
        let storage = Arc::new(FakeStorage::new(&registers));
        let (a, b) = (pool("a"), pool("b"));
        let logs = SharedLogs::default();
        let x = logs.node(&registers, &storage, &[a.clone(), b.clone()], "x", 1);
        let y = logs.node(&registers, &storage, &[b.clone(), a.clone()], "y", 2);
        let db = created(&registers, &x, "n").await;
        let records = registers.control_records();
        for pool in [&a, &b] {
            records.bind_pool_domain(pool, &rtdb_identity_records::issuer_records::StorageBinding::in_memory("one")).await.unwrap();
        }
        let dispatch = Arc::new(StoppingDispatch { source: x.acts.clone(), destination: y.acts.clone(), stop: Mutex::new(stop) });
        let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), x.acts.cell().clone(), records.clone(), HistoryPolicy::default(),
            30_000, dispatch.clone(), rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Control { principal: "operator".into() };
        let key = ReceiptKey { issued_at_millis: 1, principal: caller.principal().into(), key: "move".into() };
        let request = LifecycleRequest::MovePool {
            name: Some(DatabaseName::parse("n").unwrap()), db, from_pool: a.clone(), to_pool: b.clone(),
            route_generation: RouteGeneration::FIRST,
        };
        assert!(desk.admit(&caller, &key, 1, request.clone()).await.is_err(), "{stop:?}");
        *dispatch.stop.lock() = Stop::Never;

        let page = records.recover_moves_page(x.acts.cell(), None).await.unwrap();
        assert!(page.next.is_none());
        let [found] = page.unfinished.as_slice() else { panic!("{stop:?}: expected one unfinished move, got {:?}", page.unfinished) };
        assert_eq!((&found.source.pool, &found.to), (&a, &b));
        assert_eq!(found.order, rtdb_cell_registers::records::Relocation::Lifecycle(key.clone()));
        let found = found.clone();
        Self { registers, x, y, a, b, db, desk, dispatch, caller, key, request, found }
    }

    async fn resume(&self, now_millis: i64) -> Result<()> {
        let budget = rtdb_cell_membership::dispatch::DispatchBudget::standard(&rtdb_effects::system::monotonic());
        self.desk.resume_recorded_move(&self.found, now_millis, &budget).await
    }

    async fn retry(&self) -> Result<LifecycleOutcome> {
        self.desk.admit(&self.caller, &self.key, 4, self.request.clone()).await.map_err(Into::into)
    }

    /// The route, the name and the log agree on `b`, nothing is left to recover, and `b` writes.
    async fn assert_moved(&self) {
        let records = self.registers.control_records();
        let cell = self.x.acts.cell();
        assert!(records.recover_moves_page(cell, None).await.unwrap().unfinished.is_empty());
        let route = records.read_named_route(cell, "n").await.unwrap().unwrap().value;
        assert_eq!((&route.pool, route.generation), (&self.b, RouteGeneration(2)));
        assert!(matches!(records.name(&self.a, "n").await.unwrap().map(|name| name.value), Some(NameRecord::Moved { pool, .. }) if pool == self.b));
        assert!(self.x.observed(&self.registers, self.db).await.left(), "the log left the source");
        assert_eq!(self.y.wake(self.db).await.unwrap(), Outcome::Writing { db: self.db });
    }
}

/// The client never comes back. The recovery page finds the move and finishes it under the client's order, a second pass
/// changes nothing, and a late retry of the client gets the same answer.
#[tokio::test]
async fn a_move_whose_control_process_stopped_is_finished_without_its_client() {
    for stop in [Stop::BeforeAdoption, Stop::BeforeReceipt, Stop::BeforeMark] {
        let m = StoppedMove::new(stop).await;
        m.resume(2).await.unwrap();
        m.resume(3).await.unwrap();
        m.assert_moved().await;
        assert!(matches!(m.retry().await.unwrap(), LifecycleOutcome::PoolMoved { to_pool, .. } if to_pool == m.b), "{stop:?}");
    }
}

/// No node of the destination can adopt. The recovery gives the database back to its source, and the client hears that its Move
/// is refused. Where the adoption landed and only its answer is lost, the recovery finishes the move. Unrun.
#[tokio::test]
async fn a_stopped_move_that_nobody_adopts_is_given_back() {
    let m = StoppedMove::new(Stop::BeforeAdoption).await;
    *m.dispatch.stop.lock() = Stop::BeforeAdoption;
    m.resume(2).await.unwrap();
    let records = m.registers.control_records();
    assert!(records.recover_moves_page(m.x.acts.cell(), None).await.unwrap().unfinished.is_empty());
    assert_eq!(records.read_named_route(m.x.acts.cell(), "n").await.unwrap().unwrap().value.pool, m.a);
    assert!(matches!(m.retry().await.unwrap(), LifecycleOutcome::Refused { .. }));
    assert_eq!(m.x.wake(m.db).await.unwrap(), Outcome::Writing { db: m.db });

    let landed = StoppedMove::new(Stop::BeforeReceipt).await;
    *landed.dispatch.stop.lock() = Stop::BeforeReceipt;
    assert!(landed.resume(2).await.is_err(), "an unanswered adoption is not told as refused");
    *landed.dispatch.stop.lock() = Stop::Never;
    landed.resume(3).await.unwrap();
    landed.assert_moved().await;
}

/// The recovery and the client's retry run at the same time, each some turns behind the other. Both finish the one move, and
/// neither is told that it failed.
#[tokio::test]
async fn a_stopped_move_is_finished_once_when_its_client_comes_back_during_the_recovery() {
    async fn behind<T>(turns: usize, work: impl std::future::Future<Output = T>) -> T {
        for _ in 0..turns { tokio::task::yield_now().await; }
        work.await
    }
    for stop in [Stop::BeforeAdoption, Stop::BeforeReceipt, Stop::BeforeMark] {
        for lead in 0..8 {
            for (recovery, client) in [(0, lead), (lead, 0)] {
                let m = StoppedMove::new(stop).await;
                let (resumed, answered) = tokio::join!(behind(recovery, m.resume(2)), behind(client, m.retry()));
                resumed.unwrap_or_else(|error| panic!("{stop:?}, recovery {recovery}, client {client}: {error:?}"));
                let answered = answered.unwrap_or_else(|error| panic!("{stop:?}, recovery {recovery}, client {client}: {error:?}"));
                assert!(matches!(answered, LifecycleOutcome::PoolMoved { to_pool, .. } if to_pool == m.b));
                m.assert_moved().await;
            }
        }
    }
}

// -------------------------------------------------------------------------------------------------
// Gate 3: a wake reports due state before returning, and a drop arms its disposal report

#[tokio::test]
async fn a_drop_records_its_end_and_reports_disposal() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let x = SharedLogs::default().node(&registers, &storage, &[p.clone()], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let name = DatabaseName::parse("n").unwrap();
    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
    let outcome = x.acts.drop_database(db, &name, record, DropScope::Ordinary).await.expect("drop");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
    assert!(x.observed(&registers, db).await.standing.is_ended());
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_some());

    let records = registers.control_records();
    let key = records.due_report_key(&p, db).unwrap();
    let report = records.due_reports().read(&key).await.unwrap().expect("due report").value;
    assert!(report.set.entries.iter().any(|purpose| matches!(purpose, DuePurpose::Dispose { .. })));
}

/// The standing only names the receipt of the packet at its fence. The Resume answers with that packet, so a receipt that is gone
/// or is of another park refuses the Resume before the standing changes, and a cut without a packet is never what the caller
/// reads.
#[tokio::test]
async fn a_missing_or_replaced_receipt_refuses_the_resume() {
    use rtdb_cell_registers::{records::ParkedSeal, standing::{KeptSeal, ResumeOrder, ResumeTarget, SuspensionId, SuspensionParty}};
    use rtdb_storage_encoding::coord::TerminalCut;

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let x = SharedLogs::default().node(&registers, &storage, &[pool("p")], "x", 1);
    let db = created(&registers, &x, "n").await;
    let identity = SuspensionId {
        database_id: db.0, writer_epoch: x.observed(&registers, db).await.writer_epoch(), retry_key: vec![7; 16],
        began_by: SuspensionParty::caller("owner"),
    };
    let suspended = x.acts.suspend(db, identity.clone()).await.unwrap();
    assert!(matches!(&suspended, LifecycleOutcome::Suspended { sealed: Some(_), .. }), "{suspended:?}");
    let view = x.acts.heads().head_view(db).await.unwrap().unwrap();
    let target = ResumeTarget { writer_epoch: identity.writer_epoch, retry_key: identity.retry_key.clone(), by: SuspensionParty::caller("owner") };
    let cut = TerminalCut { position: view.position.0, time_micros: view.time_micros };
    let order = ResumeOrder {
        key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [1; 32], retry_key: vec![1; 16],
    };
    let parked = state_of(&x.observed(&registers, db).await);
    let (records, cell) = (registers.control_records(), x.acts.cell());
    let kept = records.parked_seal(cell, db).await.unwrap().expect("the park kept its receipt");

    let another = ParkedSeal { writer_epoch: kept.writer_epoch + 1, sealed: KeptSeal::decode(&[0, 0, 0, 0, 0, 0, 0, 7, 1]).unwrap() };
    for replaced_by in [Some(&another), None] {
        records.forget_parked_seal(cell, db).await.unwrap();
        if let Some(another) = replaced_by { records.keep_parked_seal(cell, db, another).await.unwrap().applied().unwrap(); }
        let refused = x.acts.resume(db, &target, cut, order.clone()).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::EVIDENCE_MISSING);
        let unread = x.acts.read(LifecycleRead::Suspension { db }).await.unwrap_err();
        assert_eq!(unread.code, rtdb_log::errors::EVIDENCE_MISSING, "the status of the suspension does not hide the damage");
        assert_eq!(state_of(&x.observed(&registers, db).await), parked, "no Resume was selected");
    }
    records.keep_parked_seal(cell, db, &kept).await.unwrap().applied().unwrap();
    assert_eq!(x.acts.suspend(db, identity).await.unwrap(), suspended);
}

/// The erase ledger loses an entry after a Resume was selected and before its writer is seated. No node opens a writer then.
/// A Suspend under another key takes the suspension over, and a Drop ends the database, before or after that Suspend.
#[tokio::test]
async fn a_resume_whose_ledger_loses_an_entry_before_the_seat_still_ends() {
    use rtdb_cell::lifecycle::acts::WakeBasis;
    use rtdb_cell_registers::standing::{ResumeOrder, ResumeTarget, Service, Standing, SuspensionId, SuspensionParty};
    use rtdb_storage_encoding::coord::TerminalCut;

    for suspends_first in [false, true] {
        let registers = registers();
        let storage = Arc::new(FakeStorage::new(&registers));
        let p = pool("p");
        let logs = SharedLogs::default();
        let (x, rival) = logs.raced_node(&registers, &storage, &p, "x", 1);
        let y = logs.node(&registers, &storage, &[p.clone()], "y", 2);
        let db = created(&registers, &x, "n").await;
        let identity = SuspensionId {
            database_id: db.0, writer_epoch: x.observed(&registers, db).await.writer_epoch(), retry_key: vec![7; 16],
            began_by: SuspensionParty::caller("owner"),
        };
        x.acts.suspend(db, identity.clone()).await.unwrap();
        let suspended = x.acts.heads().head_view(db).await.unwrap().unwrap();
        let target = ResumeTarget { writer_epoch: identity.writer_epoch, retry_key: identity.retry_key.clone(), by: SuspensionParty::caller("owner") };
        let cut = TerminalCut { position: suspended.position.0, time_micros: suspended.time_micros };
        let order = ResumeOrder {
            key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [1; 32], retry_key: vec![1; 16],
        };

        // The log answers nobody from the moment at which the Resume opens it, which is after its selection.
        let down = logs.clone();
        rival.comes_first(async move { down.set_heads_down(true) });
        x.acts.resume(db, &target, cut, order.clone()).await.unwrap_err();
        logs.set_heads_down(false);
        let selected = y.acts.heads().head_view(db).await.unwrap().unwrap();
        assert!(selected.standing.is_resuming());
        storage.lose_erase_entry(db, 5).await;

        let refused = y.acts.resume(db, &target, cut, order).await.unwrap_err();
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
        y.acts.wake(db, WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err();
        assert_eq!(y.acts.heads().head_view(db).await.unwrap().unwrap(), selected, "neither withdraws the Resume nor seats a writer");

        if suspends_first {
            let later = SuspensionId { writer_epoch: selected.writer_epoch, retry_key: vec![8; 16], ..identity.clone() };
            y.acts.suspend(db, later.clone()).await.expect("the later order takes the suspension over");
            let held = y.acts.heads().head_view(db).await.unwrap().unwrap();
            assert!(matches!(&held.standing, Standing::Live {
                service: Service::Suspended { identity: stands, .. }, quarantine: None, ..
            } if *stands == later));
            assert_eq!((held.position, held.writer_epoch), (suspended.position, suspended.writer_epoch), "nobody wrote under the Resume");
            y.acts.wake(db, WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err();
        }
        let name = DatabaseName::parse("n").unwrap();
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
        // The parked database can owe an owner counter. Nobody can read or deliver it, so it does not keep the Drop.
        let outcome = y.acts.drop_database(db, &name, record, DropScope::Ordinary).await.expect("a Drop ends it");
        let LifecycleOutcome::Dropped { database, record, .. } = outcome else { panic!("dropped: {outcome:?}") };
        assert_eq!((database, record.counters.lost), (db, None), "nobody could count what it owed");
        assert!(y.observed(&registers, db).await.standing.is_ended());
        assert!(y.seats.held(db).is_none(), "no writer opened on the way");
    }
}

/// Another process took the log from a writer. The node lets that writer go, and the lost entry of an erase ledger refuses the
/// next one. Nobody asks for the database after that.
#[tokio::test]
async fn a_lost_writer_whose_successor_is_refused_is_told_and_tried_again_though_nobody_asks() {
    use rtdb_cell::lifecycle::seats::refused_open::OPEN_REFUSED_TOTAL;
    use rtdb_cell::maintenance::due_queue::DueKind;

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let logs = SharedLogs::default();
    let x = logs.node(&registers, &storage, &[p.clone()], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let lost = x.seats.held(db).expect("the wake seated a writer");
    logs.log(9, &p).log.open_writer(DatabaseId::from(db.0)).await.expect("another process takes the log");
    storage.lose_erase_entry(db, 5).await;
    let awake = async || {
        let armed = registers.timers().markers_of(&p, &db.to_string()).await.unwrap();
        armed.into_iter().any(|marker| marker.kind == DueKind::Awake)
    };
    assert!(!awake().await);
    storage.incidents();

    let budget = rtdb_cell_membership::dispatch::DispatchBudget::standard(&rtdb_effects::system::monotonic());
    assert!(x.acts.release_seat(db, &lost, &budget).await.unwrap());
    assert_eq!(x.wake(db).await.unwrap_err().code, rtdb_erase_ledger::errors::ERASE_LEDGER);
    assert!(x.seats.held(db).is_none());
    assert!(storage.incidents().iter().any(|told| told.kind == OPEN_REFUSED_TOTAL && told.database == Some(db.0.to_string())));
    assert!(awake().await, "the pool tries again by itself");
    assert!(x.due_runner.fire_purpose(db, &DuePurpose::Awake { at_micros: 0 }).await.is_err(), "a refused try is a failure, so it backs off");
}

/// The due of a lost writer wakes with [`WakeBasis::Reevaluate`](rtdb_cell::lifecycle::acts::WakeBasis). It finds the writer
/// that a request opened first.
#[tokio::test]
async fn the_due_of_a_lost_writer_keeps_one_that_opened_meanwhile() {
    use rtdb_cell::lifecycle::acts::WakeBasis;

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let x = SharedLogs::default().node(&registers, &storage, &[pool("p")], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let (seat, before) = (x.seats.held(db).unwrap(), x.observed(&registers, db).await.version());
    assert_eq!(x.acts.wake(db, WakeBasis::Reevaluate, SeatKind::Serving).await.unwrap(), Outcome::Writing { db });
    assert!(Arc::ptr_eq(&seat, &x.seats.held(db).unwrap()));
    assert_eq!(x.observed(&registers, db).await.version(), before, "no second open");
}

/// §2.10-H.19 U7 (HC7): an End is refused, retryable `hold-draining`, while the family slot holds an instance its database
/// issued, and goes through once that instance is removed. GUESSED fixture: a created database's birth record names it the
/// founder of its own family, so its slot is keyed by its own id.
#[tokio::test]
async fn a_drop_waits_while_an_instance_its_database_issued_stands() {
    use rtdb_format_keys::log_record::scope::{FreezeAttempt};
    use rtdb_unit_store::{lineage::fork_fence::ForkFence, lineage::fork_fence::HoldOpen};

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let x = SharedLogs::default().node(&registers, &storage, &[p.clone()], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let store = storage.unit_store();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
    let hold = ForkFence::hold(db.0, db.0, [2; 32], attempt, Default::default());
    let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the instance opens") };

    let name = DatabaseName::parse("n").unwrap();
    let record = || DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
    let refused = x.acts.drop_database(db, &name, record(), DropScope::Ordinary).await.expect_err("End with a live instance");
    assert!(refused.message.as_deref().is_some_and(|message| message.starts_with("hold-draining")), "{refused:?}");
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_none(), "nothing of the End was sealed");

    hold.close(&store).await.unwrap();
    let outcome = x.acts.drop_database(db, &name, record(), DropScope::Ordinary).await.expect("drop once drained");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
}

/// The records that disposed relatives left are read as they stand, by the database that carries the flag and no other.
#[tokio::test]
async fn the_lost_erases_of_a_database_are_read_from_the_records_its_disposed_relatives_left() {
    use rtdb_cell::lifecycle::desk::LostErases;
    use rtdb_unit_store::lineage::{
        owed_erase::{self, NamedErase, OwedErase},
        unread::{self, DisposedUnread, UnreadableProof, UnreadableRange},
    };
    use std::collections::{BTreeMap, BTreeSet};

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let x = SharedLogs::default().node(&registers, &storage, &[pool("p")], "x", 1);
    let (db, other) = (created(&registers, &x, "n").await, created(&registers, &x, "m").await);
    let read = async |db| match x.acts.read(LifecycleRead::LostErases { db }).await.unwrap() {
        LifecycleReadAnswer::LostErases(lost) => lost,
        _ => panic!("a read of lost erases answers with them"),
    };
    assert_eq!(read(db).await, LostErases::default());

    let (first, second) = (uuid::Uuid::from_u128(0xd1), uuid::Uuid::from_u128(0xd2));
    let lost = UnreadableRange { from: 4, through: 9, proof: UnreadableProof::Attested { at_ms: 5 } };
    let owed = OwedErase {
        database: first, end: 9, erased_through: Some(2), last_masking: 7, unreadable: vec![lost.clone()],
        named: vec![NamedErase {
            position: 5, erase_ids: vec!["05".into()], rows: BTreeMap::from([("public.docs".into(), BTreeSet::from(["07".into()]))]),
            units: Vec::new(), unread: None,
        }],
        refusal: "refused".into(), relatives: BTreeSet::from([db.0]),
    };
    let unread = DisposedUnread {
        database: second, end: 9, uncertified: vec![(4, 9)], not_asked: Vec::new(), unreadable: vec![lost],
        expected_version: 4, erased_through: None, last_masking: 7, relatives: BTreeSet::from([db.0]),
    };
    let store = storage.unit_store();
    owed_erase::record(&store, &owed).await.unwrap();
    unread::record(&store, &unread).await.unwrap();
    assert_eq!(read(db).await, LostErases { owed: vec![owed], unread: vec![unread] });
    assert_eq!(read(other).await, LostErases::default(), "no record flags the other database");
}

/// The due of an erase by unit fires `NodePoolDueWork::destroy_frames`. It asks to come back while the member's log,
/// a root from before the erase or a key lease can still show the unit, and it is done exactly when the erase records that
/// the frames and the images are gone. It wakes nothing.
#[tokio::test]
async fn the_due_of_a_typed_erase_is_done_only_once_the_frames_and_images_of_its_member_are_gone() {
    use rtdb_history::attachment::due::AfterErase;
    use rtdb_cell::maintenance::due_runner::FireOutcome;
    use rtdb_erasure::{Collector, Reclamation, progress::EraseProgressRecords};
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
    use rtdb_submit::submit::{EraseScope, Evidence, Mutation, PutRow, Submit, Term};

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let shared = SharedLogs::default();
    // The node times its writes by the host's clock.
    let mut now = wall_millis() * 1_000;
    let x = shared.node(&registers, &storage, &[pool("p")], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let table = TableName::new("app", "rows").unwrap();
    let seat = x.seats.held(db).expect("the wake seated a writer");
    let submit = async |retry: u8, ops: Vec<Mutation>| {
        let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
        let (receipt, _) = seat.handle().adapter_submit(epoch, [7; 32], Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId::from(db.0)).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
            guards: vec![], ops, within: None,
        }, None, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "submit {retry} applies");
    };
    submit(1, vec![
        Mutation::Define(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        }),
        Mutation::Put {
            table,
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![1] }, units: [b"unit/private".to_vec()].into(),
                valid_from: None, valid_to: None, expires: None,
                columns: [("value".into(), Term::Value(Value::Binary(b"personal".to_vec())))].into(),
            },
        },
    ]).await;
    seat.maintenance().retained_root(None).await.expect("a root from before the erase");
    // An erase waits until the time of the writes before it has passed.
    now += 60_000_000;
    shared.set_time(now);
    submit(2, vec![Mutation::Erase(EraseScope { scope_keys: [b"unit/private".to_vec()].into() })]).await;
    seat.maintenance().retained_root(None).await.expect("a root that reflects the erase");

    let erasure = storage.erasure(&x.log);
    let outcomes = Collector::over(&erasure, x.log.log.clone()).run_erasures(db.0).await.unwrap();
    let (position, _) = outcomes.into_iter().next().expect("the erase has a ledger entry");
    let due = DuePurpose::AfterErase(AfterErase::destroy_frames(db.0, position, db.0, rtdb_value::timestamp::Timestamp(now)));
    let fire = async || {
        let outcome = x.due_runner.fire_purpose(db, &due).await.unwrap();
        let store = storage.unit_store();
        let seen = EraseProgressRecords::new(store.as_ref(), "test").evidence(db.0, position).await.unwrap();
        let gone = (seen.frames_destroyed(db.0), seen.images_retired(db.0));
        assert!(matches!(outcome, FireOutcome::Done | FireOutcome::Later { .. }), "{outcome:?}");
        assert_eq!(outcome == FireOutcome::Done, gone == (true, true), "the due says what the erase records: {gone:?}");
        gone
    };
    assert_eq!(fire().await, (false, false), "the log and the older root still hold the unit");

    drop(seat);
    x.acts.park(db).await.expect("park");
    let mut gone = (false, false);
    for _ in 0..4 {
        // Past the collection grace and every key lease, and far before the deadline of the erase.
        now += 40_000_000_000;
        shared.set_time(now);
        Reclamation::over(&erasure, x.log.log.clone()).collect_db(db.0).await.unwrap();
        gone = fire().await;
        if gone == (true, true) { break; }
    }
    assert_eq!(gone, (true, true), "the log is trimmed and the older root is collected");
    assert_eq!(fire().await, (true, true), "a repeated fire finds the record");
    assert!(x.observed(&registers, db).await.is_parked(), "no fire woke the member");
}

/// A quarantined database has no writer that could drain its instance, so its Drop does not wait for it. The instance
/// still stands after the End: only the disposal removes it, once the masking mark is closed.
#[tokio::test]
async fn a_quarantined_drop_leaves_the_instance_its_database_issued_to_its_disposal() {
    use rtdb_format_keys::log_record::scope::FreezeAttempt;
    use rtdb_unit_store::{lineage::fork_fence::ForkFence, lineage::fork_fence::HoldOpen};

    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let x = SharedLogs::default().node(&registers, &storage, &[p.clone()], "x", 1);
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let store = storage.unit_store();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
    let hold = ForkFence::hold(db.0, db.0, [2; 32], attempt, Default::default());
    let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the instance opens") };

    let evidence_digest = fault(&registers, &x, db).await.digest();
    let version = x.observed(&registers, db).await.version();

    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
    let scope = DropScope::Quarantined { version, evidence_digest };
    let outcome = x.acts.drop_database(db, &DatabaseName::parse("n").unwrap(), record, scope).await.expect("no writer can drain it");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
    assert!(ForkFence::stands(&store, db.0, db.0).await.unwrap(), "the End alone does not release the held units");
}

/// The parent's history is in dispute, so no fork copies it, whatever cut the fork asks for.
#[tokio::test]
async fn a_quarantined_parent_is_not_forked() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let x = SharedLogs::default().node(&registers, &storage, &[p.clone()], "x", 1);
    let parent = created(&registers, &x, "n").await;
    assert_eq!(x.wake(parent).await.expect("wake"), Outcome::Writing { db: parent });

    fault(&registers, &x, parent).await;
    let quarantined = state_of(&x.observed(&registers, parent).await);

    let child = Db(uuid::Uuid::from_u128(77));
    for cut in [0, 1] {
        let refused = x.acts.fork(parent, child, &DatabaseName::parse("copy").unwrap(), cut, None)
            .await.unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::WRITER_QUARANTINED);
    }
    let records = registers.control_records();
    assert!(records.read_standing(x.acts.cell(), child).await.unwrap().is_none(), "no child was born");
    assert!(records.name(&p, "copy").await.unwrap().is_none());
    assert_eq!(state_of(&x.observed(&registers, parent).await), quarantined);
}

// -------------------------------------------------------------------------------------------------
// Gate 4: a stale ring redirects to the writer

#[tokio::test]
async fn another_pool_cannot_replace_an_unfinished_lifecycle_route() {
    let registers = registers();
    let cell = Cell::new("c");
    let routes = Control { registers: registers.directory().clone(), cell: cell.clone() };
    let (a, b) = (pool("a"), pool("b"));
    let db = Db(uuid::Uuid::from_u128(1));
    routes.registers.control_records().claim_route(&routes.cell, "orders", &a, db, true).await.unwrap();
    assert_eq!(routes.registers.control_records().claim_route(&routes.cell, "orders", &b, db, false).await.unwrap_err().code.name, "rtdb/name-taken");
    assert_eq!(registers.control_records().read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, a);
}

#[tokio::test]
async fn a_redirect_uses_the_writer_without_modifying_the_membership_rank() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::new(&registers));
    let p = pool("p");
    let shared = SharedLogs::default();
    let x = shared.node(&registers, &storage, &[p.clone()], "x", 1);
    let y = shared.node(&registers, &storage, &[p.clone()], "y", 2);
    advertise(&registers, &p, "x", key(1)).await;
    let db = created(&registers, &x, "n").await;
    let wall = rtdb_effects::system::wall();
    let edge = Edge::new(registers.directory().clone(), Cell::new("c"), Duration::from_secs(60), None, Arc::clone(&wall));
    let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let client = rtdb_cell_membership::membership::MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity_records::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity_records::PoolAddress::new("c", "observer").unwrap()), authority.trust(), &wall).unwrap();
    edge.membership().refresh_node(registers.directory(), &client, &p, &NodeId::new("x"), wall.as_ref(), Duration::from_secs(10), false).await.unwrap();

    let resolved = edge.resolve("n").await.expect("resolve");
    assert_eq!(resolved.candidates.iter().map(|candidate| candidate.key.node.as_str()).collect::<Vec<_>>(), vec!["x"]);

    x.parked(&registers, db).await;
    advertise(&registers, &p, "y", key(2)).await;
    assert_eq!(y.wake(db).await.expect("y wakes"), Outcome::Writing { db });
    let answer = x.wake(db).await.expect("x answers");
    assert_eq!(answer, Outcome::Redirect { writer: key(2) });
    let deadline = &rtdb_cell_membership::dispatch::DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_secs(10));
    let EdgeNext::To(writer) = edge.follow("n", &p, db, &answer, deadline).await.expect("follow") else {
        panic!("no redirect");
    };
    assert_eq!(writer.node().as_str(), "y");
    assert_eq!(writer.addr(), "y:7000");
    assert_eq!(edge.ring(&p, db)[0].key.node.as_str(), "x");
}
