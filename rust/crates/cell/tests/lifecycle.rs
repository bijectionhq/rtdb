#![recursion_limit = "256"]

//! Gate tests over the cell fixture (`LifecycleActs`, `Seats`, `NodeHeads`, `PoolHeads`, `DueRunner`)
//! with hooked in-memory Logkeeper logs.

#[allow(dead_code)]
mod support;

use rtdb_value::coord::HOME_OWNER;
use rtdb_store::ObjectRead;
use support::cell::*;

use std::sync::atomic::{AtomicBool, Ordering};

use logkeeper_contract::EndCause;
use rtdb_cell_due::due::DuePurpose;
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, CallerScope, DropScope, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer,
    LifecycleRequest,
};
use rtdb_cell::seat::SeatKind;
use rtdb_cell_due::due_store::DueStore;
use rtdb_cell_records::standing::ReceiptKey;
use rtdb_cell_records::records::{DropRecord, HistoryPolicy, NameRecord, RouteGeneration};
use rtdb_cell_membership::routing::{CellRouter as Edge, Next as EdgeNext, RouteControl as Control};

async fn created<L>(registers: &DueStore, node: &Node<L>, name: &str) -> Db {
    node.create(registers, name, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.expect("create")
}

// -------------------------------------------------------------------------------------------------
// Gate 1: one winning seal

#[tokio::test]
async fn two_wakes_from_one_head_install_one_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let hooked = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p, hooked.clone())], "y", key(2));
    let db = created(&registers, &x, "n").await;

    parked_checkpoint(&x, db).await;
    let before = head(&x.log, db).await.version;
    let rival = Arc::clone(&x.acts);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.wake(db, rtdb_cell::lifecycle::acts::WakeBasis::Ordinary, SeatKind::Serving).await.expect("x wakes"), Outcome::Writing { db });
    }));
    assert_eq!(y.wake(db).await.expect("y wakes"), Outcome::Redirect { writer: key(1) });
    let current = head(&x.log, db).await;
    assert!(matches!(current.value, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(current.version, HeadVersion(before.0 + 1), "exactly one seal won");
    assert!(x.seats.held(db).is_some());
    assert!(y.seats.held(db).is_none());
}

// -------------------------------------------------------------------------------------------------
// Gate 2: a pool move rehomes the checkpoint in its single head

struct MoveDispatch {
    source: Arc<LifecycleActs>,
    destination: Arc<LifecycleActs>,
    source_log: PoolLog,
    parked: Mutex<Option<Versioned<Head>>>,
    after_prepare: Box<dyn Fn(&Versioned<Head>) + Send + Sync>,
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
            let observed = head(&self.source_log, db).await;
            (self.after_prepare)(&observed);
            *self.parked.lock() = Some(observed);
        }
        Ok(result)
    }

    async fn read(&self, _: &Pool, read: LifecycleRead, _budget: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}");
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

async fn run_move<L>(
    registers: &DueStore, source: &Node<L>, destination: &Node<L>, name: DatabaseName, db: Db,
    after_prepare: impl Fn(&Versioned<Head>) + Send + Sync + 'static,
) -> Result<(LifecycleOutcome, Versioned<Head>)> {
    let records = registers.control_records();
    for pool in [source.acts.pool(), destination.acts.pool()] {
        records.bind_pool_domain(pool, &rtdb_identity::issuer_records::StorageBinding::in_memory("one")).await?;
    }
    let dispatch = Arc::new(MoveDispatch {
        source: source.acts.clone(), destination: destination.acts.clone(), source_log: source.log.clone(),
        parked: Mutex::new(None), after_prepare: Box::new(after_prepare),
    });
    let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), source.acts.cell().clone(), records, HistoryPolicy::default(), 30_000,
        dispatch.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
    let caller = CallerScope::Control { principal: "operator".into() };
    let key = ReceiptKey { issued_at_millis: 1, principal: caller.principal().into(), key: "move".into() };
    let outcome = desk.admit(&caller, &key, 1, LifecycleRequest::MovePool {
        name: Some(name), db, from_pool: source.acts.pool().clone(), to_pool: destination.acts.pool().clone(),
        route_generation: RouteGeneration::FIRST,
    }).await?;
    let parked = dispatch.parked.lock().take().expect("expected the prepared source head");
    Ok((outcome, parked))
}

#[tokio::test]
async fn a_pool_move_rehomes_the_same_parked_head() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let logs = ScopedLogs::new();
    let x = logs.node(&registers, &storage, vec![a.clone(), b.clone()], "x", key(1));
    let y = logs.node(&registers, &storage, vec![b.clone(), a.clone()], "y", key(2));
    let name = DatabaseName::parse("n").unwrap();
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let (outcome, parked) = run_move(&registers, &x, &y, name, db, |_| {}).await.expect("move");
    assert!(matches!(
        outcome,
        LifecycleOutcome::PoolMoved { database, to_pool, route_generation: RouteGeneration(2), .. } if database == db && to_pool == b
    ));

    let adopted = head(&y.log, db).await;
    assert_eq!(adopted.pool, pool_id(&b).expect("pool"));
    assert_eq!(adopted.value, parked.value);
    assert_eq!(head(&x.log, db).await, adopted);
    assert_eq!(adopted.version, HeadVersion(parked.version.0 + 2));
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
    x: Node<logkeeper::Log>,
    y: Node<logkeeper::Log>,
    a: Pool,
    b: Pool,
    db: Db,
    order: rtdb_cell_records::records::Relocation,
    authority: rtdb_cell_records::records::MoveAuthority,
}

impl AdmittedMove {
    async fn new() -> Self {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let (a, b) = (pool("a"), pool("b"));
        let logs = ScopedLogs::new();
        let x = logs.node(&registers, &storage, vec![a.clone(), b.clone()], "x", key(1));
        let y = logs.node(&registers, &storage, vec![b.clone(), a.clone()], "y", key(2));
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

    async fn quarantine(&self) {
        use rtdb_cell_records::{records::QuarantineEvidenceRecord, standing::Quarantine};
        let incident = QuarantineEvidenceRecord { database: self.db, genesis: vec![1], held: Some(vec![2]), sent: vec![3] };
        let evidence_digest = incident.digest();
        let records = self.registers.control_records();
        let at = records.quarantine_evidence_key(self.x.acts.cell(), self.db, &evidence_digest).unwrap();
        records.quarantine_evidence().create(&at, &incident).await.unwrap();
        let mark = Quarantine { evidence_digest, verified_through: None };
        self.x.acts.heads().apply_seal(self.db, rtdb_cell::lifecycle::acts::SealOp::RecordQuarantine { mark }).await.unwrap();
    }

    /// The operator accepts the disputed history.
    async fn clear(&self) {
        let (expected_version, _, standing) = self.x.acts.heads().read_standing(self.db).await.unwrap();
        let next_standing = standing.step(rtdb_cell_records::standing::StandingEvent::ClearQuarantine).unwrap();
        self.x.acts.heads().apply_seal(self.db, rtdb_cell::lifecycle::acts::SealOp::CommitStanding { expected_version, next_standing }).await.unwrap();
    }
}

async fn admit_move(
    registers: &DueStore, cell: &rtdb_store::register::Cell, from: &Pool, to: &Pool, db: Db, order: u128,
) -> (rtdb_cell_records::records::Relocation, rtdb_cell_records::records::MoveAuthority) {
    use rtdb_cell_records::records::{MoveAdmission, MoveAuthority, MoveReservation, Relocation};
    let records = registers.control_records();
    let generation = records.read_route(cell, db).await.unwrap().unwrap().value.generation;
    let order = Relocation::Balance(uuid::Uuid::from_u128(order));
    let MoveReservation::Selected(admission) = records.reserve_route_move(
        cell, from, to, db, generation, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected an admitted move") };
    (order, MoveAuthority::Route(admission))
}

/// Desk A judges the quarantined source, the operator clears the quarantine, and desk B sends the same move again before A
/// releases the route. B finds the refusal on the head, so the route and the head stay in one pool. A later move is free.
#[tokio::test]
async fn a_refused_move_is_never_made_after_its_quarantine_is_cleared() {
    let m = AdmittedMove::new().await;
    m.quarantine().await;
    let refused = m.refuse().await.unwrap();
    assert!(matches!(&refused, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_records::errors::MOVE_CONFLICT.name));
    m.clear().await;

    let before = head(&m.x.log, m.db).await;
    assert_eq!(m.fence().await.unwrap_err().code, rtdb_cell_records::errors::MOVE_CONFLICT);
    assert!(m.adopt().await.is_err());
    assert_eq!(head(&m.x.log, m.db).await, before);
    assert_eq!(m.refuse().await.unwrap(), refused, "a retry of either desk gets the same refusal");
    m.abort().await;
    assert!(m.refuse().await.is_err(), "a late refusal cannot touch a head whose route left the move");

    let (_, authority) = admit_move(&m.registers, m.x.acts.cell(), &m.a, &m.b, m.db, 2).await;
    let next = AdmittedMove { authority, ..m };
    next.fence().await.unwrap();
    next.adopt().await.unwrap();
    assert_eq!(head(&next.x.log, next.db).await.pool, pool_id(&next.b).unwrap());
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
    assert_eq!(closes().await.unwrap_err().code, rtdb_cell_records::errors::POOL_NOT_EMPTY);
    cleared.adopt().await.unwrap();
    assert!(cleared.refuse().await.is_err());
    assert_eq!(closes().await.unwrap_err().code, rtdb_cell_records::errors::POOL_NOT_EMPTY, "the head is in this pool");
}

/// The destination never answers. The source takes the fenced head back and writes again, a late fence and a late adoption find
/// the refusal, and a new move is free. Unrun.
#[tokio::test]
async fn a_fenced_source_takes_its_database_back() {
    let m = AdmittedMove::new().await;
    m.fence().await.unwrap();
    assert!(!matches!(m.x.wake(m.db).await, Ok(Outcome::Writing { .. })), "nobody serves a fenced database");
    let refused = m.refuse().await.unwrap();
    assert!(matches!(&refused, LifecycleOutcome::Refused { code, .. } if code == rtdb_cell_records::errors::MOVE_CONFLICT.name));
    assert_eq!(m.fence().await.unwrap_err().code, rtdb_cell_records::errors::MOVE_CONFLICT);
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
        let stopped = || Err(Anomaly::from_code(rtdb_log::errors::REFUSED_UNAVAILABLE, "the control process stopped"));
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
    x: Node<logkeeper::Log>,
    y: Node<logkeeper::Log>,
    a: Pool,
    b: Pool,
    db: Db,
    desk: LifecycleDesk,
    dispatch: Arc<StoppingDispatch>,
    caller: CallerScope,
    key: ReceiptKey,
    request: LifecycleRequest,
    found: rtdb_cell_records::records::UnfinishedMove,
}

impl StoppedMove {
    async fn new(stop: Stop) -> Self {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let (a, b) = (pool("a"), pool("b"));
        let logs = ScopedLogs::new();
        let x = logs.node(&registers, &storage, vec![a.clone(), b.clone()], "x", key(1));
        let y = logs.node(&registers, &storage, vec![b.clone(), a.clone()], "y", key(2));
        let db = created(&registers, &x, "n").await;
        let records = registers.control_records();
        for pool in [&a, &b] {
            records.bind_pool_domain(pool, &rtdb_identity::issuer_records::StorageBinding::in_memory("one")).await.unwrap();
        }
        let dispatch = Arc::new(StoppingDispatch { source: x.acts.clone(), destination: y.acts.clone(), stop: Mutex::new(stop) });
        let desk = LifecycleDesk::new(&rtdb_effects::system::effects(), x.acts.cell().clone(), records.clone(), HistoryPolicy::default(),
            30_000, dispatch.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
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
        assert_eq!(found.order, rtdb_cell_records::records::Relocation::Lifecycle(key.clone()));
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

    /// The route, the name and the head agree on `b`, nothing is left to recover, and `b` writes.
    async fn assert_moved(&self) {
        let records = self.registers.control_records();
        let cell = self.x.acts.cell();
        assert!(records.recover_moves_page(cell, None).await.unwrap().unfinished.is_empty());
        let route = records.read_named_route(cell, "n").await.unwrap().unwrap().value;
        assert_eq!((&route.pool, route.generation), (&self.b, RouteGeneration(2)));
        assert!(matches!(records.name(&self.a, "n").await.unwrap().map(|name| name.value), Some(NameRecord::Moved { pool, .. }) if pool == self.b));
        assert_eq!(head(&self.y.log, self.db).await.pool, pool_id(&self.b).unwrap());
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
// Gate 3: forged head certificates are refused before any CAS or adoption

#[tokio::test]
async fn a_parked_move_with_a_forged_certificate_is_refused_before_adoption() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let logs = ScopedLogs::new();
    let forged = logs.forged_move_view();
    let x = logs.node(&registers, &storage, vec![a.clone(), b.clone()], "x", key(1));
    let y = logs.node_with_registers(&registers, &storage, vec![b.clone(), a.clone()], "y", key(2), forged.clone());
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    x.seats.append_history_window(db, Duration::from_secs(60 * 60)).await.unwrap();
    let name = DatabaseName::parse("n").unwrap();
    let prepared = Arc::new(Mutex::new(None));
    let refusal = run_move(&registers, &x, &y, name, db, {
        let forged = forged.clone();
        let prepared = prepared.clone();
        move |head| {
            *prepared.lock() = Some(head.clone());
            forged.arm();
        }
    }).await.unwrap_err();
    assert!(forged.was_read());
    assert_eq!(refusal.code.name, "rtdb/fence-certificate");
    let prepared = prepared.lock().take().expect("the source prepared the move");
    assert_eq!(prepared.pool, pool_id(&a).unwrap());
    assert_eq!(head(&x.log, db).await, prepared);
    assert!(registers.control_records().name(&b, "n").await.expect("name").is_none());
}

#[tokio::test]
async fn a_wake_from_a_cold_head_with_a_forged_certificate_is_refused_before_its_cas() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let forged = shared.as_writer(key(2));
    let y = node(&registers, &storage, vec![(p, forged.clone())], "y", key(2));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    x.acts.park(db).await.expect("park");
    let parked = head(&x.log, db).await;
    forged.forge(forged_minority);

    assert_eq!(y.wake(db).await.unwrap_err().code.name, "rtdb/fence-certificate");
    assert_eq!(head(&x.log, db).await, parked, "no CAS");
    assert!(y.seats.held(db).is_none());
}

// -------------------------------------------------------------------------------------------------
// Gate 4: a wake reports due state before returning, and a drop arms its disposal report

#[tokio::test]
async fn a_drop_seals_end_and_reports_disposal() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = ScopedLogs::new().node(&registers, &storage, vec![p.clone()], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let name = DatabaseName::parse("n").unwrap();
    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let outcome = x.acts.drop_database(db, &name, record, DropScope::Ordinary, None).await.expect("drop");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
    assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }));
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_some());

    let records = registers.control_records();
    let key = records.due_report_key(&p, db).unwrap();
    let report = records.due_reports().read(&key).await.unwrap().expect("due report").value;
    assert!(report.set.entries.iter().any(|purpose| matches!(purpose, DuePurpose::Dispose { .. })));
}

/// At `u64::MAX - 2` no wake or takeover fits. A Hot head whose writer is gone can then neither park nor be seated,
/// so the drop ends it directly, on its own node or on another. With one more version left the same drop is refused, and
/// so is a drop on another node while the writer's own node still advertises itself.
#[tokio::test]
async fn a_drop_ends_a_hot_head_that_no_node_can_seat_or_park() {
    for elsewhere in [false, true] {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let p = pool("p");
        let logs = ScopedLogs::new();
        let x = logs.node(&registers, &storage, vec![p.clone()], "x", key(1));
        let y = logs.node(&registers, &storage, vec![p.clone()], "y", key(2));
        let db = created(&registers, &x, "n").await;
        assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
        x.seats.append_history_window(db, Duration::from_secs(60 * 60)).await.unwrap();
        x.seats.release(db).await;
        tokio::time::sleep(Duration::from_secs(1)).await;

        let dropper = if elsewhere { &y } else { &x };
        let name = DatabaseName::parse("n").unwrap();
        let record = || DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
        let address = x.log.database(db.0).db.clone();
        logs.advance_head(&address, HeadVersion(u64::MAX - 3)).await;
        let refused = dropper.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.unwrap_err();
        assert_eq!(refused.code, rtdb_database::errors::DATABASE_NOT_HELD);
        assert!(matches!(head(&x.log, db).await.value, Head::Hot { .. }));

        logs.advance_head(&address, HeadVersion(u64::MAX - 2)).await;
        assert!(dropper.wake(db).await.is_err());
        if elsewhere {
            advertise(&registers, &p, &log_member(key(1)), key(1)).await;
            let routed = y.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.unwrap_err();
            assert_eq!(routed.code, rtdb_database::errors::DATABASE_NOT_HELD, "the dispatcher sends the drop to its writer");
            assert!(matches!(head(&x.log, db).await.value, Head::Hot { .. }));
            expire(&registers, &p, &log_member(key(1))).await;
        }
        let outcome = dropper.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.expect("the direct End");
        assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
        let ended = head(&x.log, db).await;
        assert_eq!(ended.version, HeadVersion(u64::MAX - 1));
        assert!(matches!(ended.value, Head::End { root: None, cause: EndCause::Terminal { last: Some(_), .. }, .. }));
        assert!(registers.control_records().dropped(&p, db).await.unwrap().is_some());
    }
}

/// A park cuts its root before its seal. At the last versions no later writer could cut that root again, so a register that
/// refuses the seal for a moment must not cost the drop its root.
#[tokio::test]
async fn a_drop_at_the_last_versions_keeps_the_root_its_park_cut_across_refused_seals() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let logs = ScopedLogs::new();
    let heads = logs.refusing_heads();
    let x = logs.node_with_registers(&registers, &storage, vec![p.clone()], "x", key(1), heads.clone());
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    x.seats.append_history_window(db, Duration::from_secs(60 * 60)).await.unwrap();
    logs.advance_head(&x.log.database(db.0).db.clone(), HeadVersion(u64::MAX - 2)).await;

    heads.refuse(2);
    let name = DatabaseName::parse("n").unwrap();
    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    x.acts.drop_database(db, &name, record, DropScope::Ordinary, None).await.expect("the same drop parks, then ends");
    assert_eq!(heads.outstanding(), 0, "the seal met both refusals");
    let ended = head(&x.log, db).await;
    assert_eq!(ended.version, HeadVersion(u64::MAX));
    assert!(matches!(ended.value, Head::End { root: Some(_), .. }));
}

/// A suspension that landed is answered from the head it sealed, so a register that then stops answering reads does not make
/// it look failed.
#[tokio::test]
async fn a_suspension_that_landed_is_answered_without_another_read_of_the_head() {
    use rtdb_cell::lifecycle::acts::{SealOp, SealOutcome};
    use rtdb_cell_records::standing::{SuspensionId, SuspensionParty};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let logs = ScopedLogs::new();
    let heads = logs.refusing_heads();
    let x = logs.node_with_registers(&registers, &storage, vec![p.clone()], "x", key(1), heads.clone());
    let db = created(&registers, &x, "n").await;
    let before = x.seats.observe(db).await.unwrap().unwrap();
    let identity = SuspensionId {
        database_id: db.0, writer_epoch: before.writer_epoch.0, retry_key: vec![7; 16], began_by: SuspensionParty::caller("owner"),
    };

    heads.refuse_reads_after_next_write();
    let landed = x.acts.heads().apply_seal(db, SealOp::Suspend { expected_version: before.head.version.0, identity }).await.unwrap();
    assert!(heads.refuses_reads(), "the head was written");
    assert!(x.seats.observe(db).await.is_err(), "a second read fails");
    assert_eq!(landed, SealOutcome::Sealed {
        version: before.head.version.0 + 1, lsn: before.head.value.recorded().0, writer_epoch: before.writer_epoch.0,
    });
}

/// The erase ledger loses an entry after a Resume was selected and before its writer is seated. No node opens a writer then.
/// A Suspend gives the suspension back at the epoch that stood, and a Drop ends the database, before or after that Suspend.
#[tokio::test]
async fn a_resume_whose_ledger_loses_an_entry_before_the_seat_still_ends() {
    use rtdb_cell::lifecycle::acts::WakeBasis;
    use rtdb_cell_records::standing::{ResumeOrder, ResumeTarget, Service, Standing, SuspensionId, SuspensionParty};
    use rtdb_value::coord::TerminalCut;

    for suspends_first in [false, true] {
        let registers = registers();
        let storage = Arc::new(FakeStorage::default());
        let p = pool("p");
        let logs = ScopedLogs::new();
        let heads = logs.refusing_heads();
        let x = logs.node_with_registers(&registers, &storage, vec![p.clone()], "x", key(1), heads.clone());
        let y = logs.node(&registers, &storage, vec![p.clone()], "y", key(2));
        let db = created(&registers, &x, "n").await;
        let before = x.seats.observe(db).await.unwrap().unwrap();
        let identity = SuspensionId {
            database_id: db.0, writer_epoch: before.writer_epoch.0, retry_key: vec![7; 16], began_by: SuspensionParty::caller("owner"),
        };
        x.acts.suspend(db, identity.clone()).await.unwrap();
        let suspended = x.acts.heads().head_view(db).await.unwrap().unwrap();
        let target = ResumeTarget { writer_epoch: identity.writer_epoch, retry_key: identity.retry_key.clone(), by: SuspensionParty::caller("owner") };
        let cut = TerminalCut { position: suspended.position.0, time_micros: suspended.time_micros };
        let order = ResumeOrder {
            key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [1; 32], retry_key: vec![1; 16],
        };

        heads.refuse_reads_after_next_write();
        x.acts.resume(db, &target, cut, order.clone()).await.unwrap_err();
        assert!(heads.refuses_reads(), "the selection is written");
        let selected = y.acts.heads().head_view(db).await.unwrap().unwrap();
        assert!(selected.standing.is_resuming());
        storage.lose_erase_entry(db, 5).await;

        let refused = y.acts.resume(db, &target, cut, order).await.unwrap_err();
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
        y.acts.wake(db, WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err();
        assert_eq!(y.acts.heads().head_view(db).await.unwrap().unwrap(), selected, "neither withdraws the Resume nor seats a writer");

        if suspends_first {
            y.acts.suspend(db, identity.clone()).await.expect("the suspension stands again");
            let held = y.acts.heads().head_view(db).await.unwrap().unwrap();
            assert!(matches!(&held.standing, Standing::Live {
                service: Service::Suspended { identity: stands, .. }, quarantine: None, ..
            } if *stands == identity));
            assert_eq!((held.position, held.writer_epoch), (suspended.position, suspended.writer_epoch), "nobody wrote under the Resume");
            y.acts.wake(db, WakeBasis::Ordinary, SeatKind::Serving).await.unwrap_err();
        }
        let name = DatabaseName::parse("n").unwrap();
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
        // The parked database can owe an owner counter. Nobody can read or deliver it, so it does not keep the Drop.
        let outcome = y.acts.drop_database(db, &name, record, DropScope::Ordinary, None).await.expect("a Drop ends it");
        let LifecycleOutcome::Dropped { database, record, .. } = outcome else { panic!("dropped: {outcome:?}") };
        assert_eq!((database, record.counters.lost), (db, None), "nobody could count what it owed");
        assert!(matches!(head(&y.log, db).await.value, Head::End { .. }));
        assert!(y.seats.held(db).is_none(), "no writer opened on the way");
    }
}

/// A fenced writer is taken down for a fresh one, which the lost entry of an erase ledger refuses. Nobody asks for the
/// database after that.
#[tokio::test]
async fn a_roll_that_loses_its_writer_is_told_and_tried_again_though_nobody_asks() {
    use rtdb_cell::lifecycle::seats::{Rolled, no_reopening, refused_open::OPEN_REFUSED_TOTAL};
    use rtdb_cell_due::due_queue::DueKind;

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = node(&registers, &storage, vec![(p.clone(), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let segment = head(&x.log, db).await.value.segment().expect("a Hot head names a segment").clone();
    x.log.database(db.0).maintenance.fence(&segment).await.expect("a fence of the writer's segment");
    storage.lose_erase_entry(db, 5).await;
    let awake = async || {
        let armed = registers.timers().markers_of(&p, &db.to_string()).await.unwrap();
        armed.into_iter().any(|marker| marker.kind == DueKind::Awake)
    };
    assert!(!awake().await);
    storage.incidents();

    let refused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match x.acts.roll(db, no_reopening()).await {
                Err(refused) => return refused,
                Ok(Rolled::Kept) => tokio::time::sleep(Duration::from_millis(50)).await,
                Ok(_) => panic!("no writer opens over the lost entry"),
            }
        }
    }).await.expect("the writer sees the fence");
    assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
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
    let storage = Arc::new(FakeStorage::default());
    let x = ScopedLogs::new().node(&registers, &storage, vec![pool("p")], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let (seat, before) = (x.seats.held(db).unwrap(), head(&x.log, db).await.version);
    assert_eq!(x.acts.wake(db, WakeBasis::Reevaluate, SeatKind::Serving).await.unwrap(), Outcome::Writing { db });
    assert!(Arc::ptr_eq(&seat, &x.seats.held(db).unwrap()));
    assert_eq!(head(&x.log, db).await.version, before, "no second open");
}

/// The keepers stop hearing an idle writer long before its node is gone. At the last versions a drop on another node leaves
/// that writer its park, and the same drop on its own node ends with the parked root.
#[tokio::test]
async fn a_drop_elsewhere_leaves_an_idle_writer_its_park_at_the_last_versions() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let logs = ScopedLogs::new();
    let x = logs.node(&registers, &storage, vec![p.clone()], "x", key(1));
    let y = logs.node(&registers, &storage, vec![p.clone()], "y", key(2));
    advertise(&registers, &p, &log_member(key(1)), key(1)).await;
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    x.seats.append_history_window(db, Duration::from_secs(60 * 60)).await.unwrap();
    logs.advance_head(&x.log.database(db.0).db.clone(), HeadVersion(u64::MAX - 2)).await;

    let name = DatabaseName::parse("n").unwrap();
    let record = || DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let routed = y.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.unwrap_err();
    assert_eq!(routed.code, rtdb_database::errors::DATABASE_NOT_HELD);
    assert_eq!(head(&x.log, db).await.version, HeadVersion(u64::MAX - 2));

    x.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.expect("the writer's node parks, then ends");
    let ended = head(&x.log, db).await;
    assert_eq!(ended.version, HeadVersion(u64::MAX));
    assert!(matches!(ended.value, Head::End { root: Some(_), .. }));
}

/// §2.10-H.19 U7 (HC7): an End is refused, retryable `hold-draining`, while the family slot holds an instance its database
/// issued, and goes through once that instance is removed. GUESSED fixture: a created database's birth record names it the
/// founder of its own family, so its slot is keyed by its own id.
#[tokio::test]
async fn a_drop_waits_while_an_instance_its_database_issued_stands() {
    use rtdb_format::log_record::scope::{FreezeAttempt};
    use rtdb_lineage::{lineage::hold_fence::HoldFence, lineage::hold_fence::HoldOpen};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = ScopedLogs::new().node(&registers, &storage, vec![p.clone()], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let store = storage.unit_store();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
    let hold = HoldFence::hold(db.0, db.0, [2; 32], attempt, Default::default());
    let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the instance opens") };

    let name = DatabaseName::parse("n").unwrap();
    let record = || DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let refused = x.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.expect_err("End with a live instance");
    assert!(refused.message.as_deref().is_some_and(|message| message.starts_with("hold-draining")), "{refused:?}");
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_none(), "nothing of the End was sealed");

    hold.close(&store).await.unwrap();
    let outcome = x.acts.drop_database(db, &name, record(), DropScope::Ordinary, None).await.expect("drop once drained");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
}

/// The records that disposed relatives left are read as they stand, by the database that carries the flag and no other.
#[tokio::test]
async fn the_lost_erases_of_a_database_are_read_from_the_records_its_disposed_relatives_left() {
    use rtdb_cell::lifecycle::desk::LostErases;
    use rtdb_lineage::lineage::{
        owed_erase::{NamedErase, OwedErase},
        unread::{DisposedUnread, UnreadableProof, UnreadableRange},
    };
    use std::collections::{BTreeMap, BTreeSet};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let x = ScopedLogs::new().node(&registers, &storage, vec![pool("p")], "x", key(1));
    let (db, other) = (created(&registers, &x, "n").await, created(&registers, &x, "m").await);
    let read = async |db| match x.acts.read(LifecycleRead::LostErases { db }).await.unwrap() {
        LifecycleReadAnswer::LostErases(lost) => lost,
        _ => panic!("a read of lost erases answers with them"),
    };
    assert_eq!(read(db).await, LostErases::default());

    let (first, second) = (uuid::Uuid::from_u128(0xd1), uuid::Uuid::from_u128(0xd2));
    let lost = UnreadableRange { from: 4, through: 9, proof: UnreadableProof::KeyRetired { segment: uuid::Uuid::from_u128(5) } };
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
        holds: "none stands".into(), erased_through: None, last_masking: 7, relatives: BTreeSet::from([db.0]),
    };
    let store = storage.unit_store();
    owed.record(&store).await.unwrap();
    unread.record(&store).await.unwrap();
    assert_eq!(read(db).await, LostErases { owed: vec![owed], unread: vec![unread] });
    assert_eq!(read(other).await, LostErases::default(), "no record flags the other database");
}

/// The due of an erase by unit fires `NodePoolDueWork::destroy_frames`. It asks to come back while the member's open segment,
/// a root from before the erase or a key lease can still show the unit, and it is done exactly when the erase records that
/// the frames and the images are gone. It wakes nothing.
#[tokio::test]
async fn the_due_of_a_typed_erase_is_done_only_once_the_frames_and_images_of_its_member_are_gone() {
    use rtdb_cell_due::{due::AfterErase, due_runner::FireOutcome};
    use rtdb_erasure::{Collector, Reclamation, progress::EraseProgressRecords};
    use rtdb_log::KeeperTime;
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, TableDef, TableName, Value},
        submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term},
    };

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let shared = SharedLog::default();
    // The node times its writes by the host's clock.
    let mut now = wall_millis() * 1_000;
    shared.set_time(now);
    let x = node(&registers, &storage, vec![(pool("p"), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });

    let table = TableName::new("app", "rows").unwrap();
    let seat = x.seats.held(db).expect("the wake seated a writer");
    let submit = async |retry: u8, ops: Vec<Mutation>| {
        let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
        let (receipt, _) = seat.handle().adapter_submit(epoch, [7; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId::from(db.0)).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
            guards: vec![], ops, alternative: None, within: None,
        }, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "submit {retry} applies");
    };
    submit(1, vec![
        Mutation::Define(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None,
        }),
        Mutation::Put {
            table,
            row: PutRow {
                bound_debits: Default::default(), id: vec![1], place: b"home".to_vec(), units: [b"unit/private".to_vec()].into(),
                valid_from: None, valid_to: None, expires: None,
                columns: [("value".into(), Term::Value(Value::Binary(b"personal".to_vec())))].into(),
            },
        },
    ]).await;
    seat.maintenance().retained_root(None).await.expect("a root from before the erase");
    // An erase waits until the time of the writes before it has passed.
    now += 60_000_000;
    shared.set_time(now);
    submit(2, vec![Mutation::Erase(EraseUnits { units: [b"unit/private".to_vec()].into(), permit: [8; 32], hold: None, requested_at: None })]).await;
    seat.maintenance().retained_root(None).await.expect("a root that reflects the erase");

    let erasure = storage.erasure();
    let log = x.log.database(db.0);
    let outcomes = Collector::over(&erasure, KeeperTime::new(&log)).run_erasures(db.0).await.unwrap();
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
    assert_eq!(fire().await, (false, false), "the open segment and the older root still hold the unit");

    drop(seat);
    x.acts.park(db).await.expect("park");
    let mut gone = (false, false);
    for _ in 0..4 {
        // Past the collection grace and every key lease, and far before the deadline of the erase.
        now += 40_000_000_000;
        shared.set_time(now);
        Reclamation::over(&erasure, KeeperTime::new(&log)).collect_db(&log).await.unwrap();
        gone = fire().await;
        if gone == (true, true) { break; }
    }
    assert_eq!(gone, (true, true), "the segment is dropped and the older root is collected");
    assert_eq!(fire().await, (true, true), "a repeated fire finds the record");
    assert!(matches!(head(&x.log, db).await.value, Head::Cold(..)), "no fire woke the member");
}

/// A node answers and decides from the record of the loss alone. A database without one is not open, and the first decision
/// about the exact loss stands.
#[tokio::test]
async fn a_node_records_the_first_decision_about_a_waiting_loss_and_answers_it_again() {
    use rtdb_cell::lifecycle::desk::{AboveEnd, LossDecisionRefusal, LossHoldDecision, LossHoldState, LossHolds, LossHoldsAnswer, LossNamed};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let x = ScopedLogs::new().node(&registers, &storage, vec![pool("p")], "x", key(1));
    let lost = created(&registers, &x, "n").await;
    let heads = x.acts.heads();
    let successor = Db(uuid::Uuid::from_u128(0x5c));
    let loss = LossNamed { database: lost.0, successor: successor.0, end_version: rtdb_value::coord::Version(109) };
    let waiting = LossHolds { loss, end_at: 9, above_end: AboveEnd::Unknown, state: LossHoldState::Waiting { since_micros: 5 } };
    let stored = serde_json::json!({
        "format": 1, "successor": successor.0, "end_at": 9, "end_version": 109, "above_end": "unknown", "state": { "state": "waiting", "since_micros": 5 },
    });
    let at = rtdb_blob::key::ObjectKey::new(format!("collection/loss-holds/{}", lost.0.simple())).unwrap();
    let read = async |db: Db| match x.acts.read(LifecycleRead::LossHolds { db }).await.unwrap() {
        LifecycleReadAnswer::LossHolds(holds) => holds,
        _ => panic!("a read of a loss answers with it"),
    };
    let decision = LossHoldDecision::Released { statement: [7; 32] };

    assert_eq!(read(lost).await, None);
    assert_eq!(heads.decide_loss_holds(loss.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::NotOpen, "no pass opened the wait yet");
    storage.unit_store().create(&at, serde_json::to_vec(&stored).unwrap().into()).await.unwrap();
    assert_eq!((read(lost).await, read(successor).await), (Some(waiting), None));

    let other = LossNamed { end_version: rtdb_value::coord::Version(9), ..loss };
    assert_eq!(heads.decide_loss_holds(other.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::Refused(LossDecisionRefusal::OtherLoss));
    assert_eq!(read(lost).await, Some(waiting), "a decision about another loss decides nothing");

    let LossHoldsAnswer::Holds(decided) = heads.decide_loss_holds(loss.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap() else { panic!("the decision is taken") };
    assert!(matches!(decided.state, LossHoldState::Decided { decision: standing, .. } if standing == decision));
    assert_eq!(heads.decide_loss_holds(loss.admit(rtdb_history::disposal::Custody::Standalone, decision).unwrap()).await.unwrap(), LossHoldsAnswer::Holds(decided), "a repeat gets the first answer");
    assert!(matches!(
        heads.decide_loss_holds(loss.admit(rtdb_history::disposal::Custody::Standalone, LossHoldDecision::Standalone).unwrap()).await.unwrap(),
        LossHoldsAnswer::Refused(LossDecisionRefusal::AlreadyDecided { decision: standing, .. }) if standing == decision
    ));
    assert_eq!(read(lost).await, Some(decided));
}

/// A quarantined database has no writer that could drain its instance, so its Drop does not wait for it. The instance
/// still stands after the End: only the disposal removes it, once the masking mark is closed.
#[tokio::test]
async fn a_quarantined_drop_leaves_the_instance_its_database_issued_to_its_disposal() {
    use rtdb_cell::lifecycle::acts::SealOp;
    use rtdb_cell_records::{records::QuarantineEvidenceRecord, standing::Quarantine};
    use rtdb_format::log_record::scope::FreezeAttempt;
    use rtdb_lineage::{lineage::hold_fence::HoldFence, lineage::hold_fence::HoldOpen};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = ScopedLogs::new().node(&registers, &storage, vec![p.clone()], "x", key(1));
    let db = created(&registers, &x, "n").await;
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    let store = storage.unit_store();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
    let hold = HoldFence::hold(db.0, db.0, [2; 32], attempt, Default::default());
    let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the instance opens") };

    let Head::Hot { genesis, .. } = head(&x.log, db).await.value else { panic!("a writing database is hot") };
    let incident = QuarantineEvidenceRecord { database: db, genesis: genesis.bytes(), held: None, sent: vec![3] };
    let evidence_digest = incident.digest();
    let records = x.acts.records();
    let at = records.quarantine_evidence_key(x.acts.cell(), db, &evidence_digest).unwrap();
    records.quarantine_evidence().create(&at, &incident).await.unwrap();
    let mark = Quarantine { evidence_digest, verified_through: None };
    x.acts.heads().apply_seal(db, SealOp::RecordQuarantine { mark }).await.expect("quarantine");
    let quarantined = head(&x.log, db).await;

    let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, counters: Default::default(), origin: Default::default(), holds: rtdb_cell_records::records::DropHolds::Unbound };
    let scope = DropScope::Quarantined { version: quarantined.version.0, evidence_digest };
    let outcome = x.acts.drop_database(db, &DatabaseName::parse("n").unwrap(), record, scope, None).await.expect("no writer can drain it");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
    assert!(HoldFence::stands(&store, db.0, db.0).await.unwrap(), "the End alone does not release the held units");
}

/// The parent's history is in dispute, so no fork copies it, whatever cut the fork asks for.
#[tokio::test]
async fn a_quarantined_parent_is_not_forked() {
    use rtdb_cell::lifecycle::acts::SealOp;
    use rtdb_cell_records::{records::QuarantineEvidenceRecord, standing::Quarantine};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let x = ScopedLogs::new().node(&registers, &storage, vec![p.clone()], "x", key(1));
    let parent = created(&registers, &x, "n").await;
    assert_eq!(x.wake(parent).await.expect("wake"), Outcome::Writing { db: parent });

    let Head::Hot { genesis, .. } = head(&x.log, parent).await.value else { panic!("a writing database is hot") };
    let incident = QuarantineEvidenceRecord { database: parent, genesis: genesis.bytes(), held: None, sent: vec![3] };
    let evidence_digest = incident.digest();
    let records = x.acts.records();
    let at = records.quarantine_evidence_key(x.acts.cell(), parent, &evidence_digest).unwrap();
    records.quarantine_evidence().create(&at, &incident).await.unwrap();
    x.acts.heads().apply_seal(parent, SealOp::RecordQuarantine { mark: Quarantine { evidence_digest, verified_through: None } })
        .await.expect("quarantine");
    let quarantined = head(&x.log, parent).await;

    let child = Db(uuid::Uuid::from_u128(77));
    for cut in [0, 1] {
        let refused = x.acts.fork(parent, child, &DatabaseName::parse("copy").unwrap(), cut, None, None, None)
            .await.unwrap_err();
        assert_eq!(refused.code, rtdb_writer::errors::WRITER_QUARANTINED);
    }
    assert!(x.log.database(child.0).head().await.is_err(), "no child was born");
    assert!(records.name(&p, "copy").await.unwrap().is_none());
    assert_eq!(head(&x.log, parent).await, quarantined);
}

// -------------------------------------------------------------------------------------------------
// Gate 5: a stale ring redirects to the writer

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
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    advertise(&registers, &p, "x", key(1)).await;
    let db = created(&registers, &x, "n").await;
    let wall = rtdb_effects::system::wall();
    let edge = Edge::new(registers.directory().clone(), Cell::new("c"), Duration::from_secs(60), None, Arc::clone(&wall));
    let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
    let client = rtdb_cell_membership::membership::MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity::PoolAddress::new("c", "observer").unwrap()), authority.trust(), &wall).unwrap();
    edge.membership().refresh_node(registers.directory(), &client, &p, &NodeId::new("x"), wall.as_ref(), Duration::from_secs(10), false).await.unwrap();

    let resolved = edge.resolve("n").await.expect("resolve");
    assert_eq!(resolved.candidates.iter().map(|candidate| candidate.key.node.as_str()).collect::<Vec<_>>(), vec!["x"]);

    parked_checkpoint(&x, db).await;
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

// -------------------------------------------------------------------------------------------------
// Gate 6 uses a scoped keeper head in head_access::logical_census::tests.

#[tokio::test]
async fn before_seal_hook_runs_once_per_seal() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let hooked = SharedLog::default().as_writer(key(1));
    let x = node(&registers, &storage, vec![(p, hooked.clone())], "x", key(1));
    let db = created(&registers, &x, "n").await;
    parked_checkpoint(&x, db).await;
    let observed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&observed);
    hooked.before_seal(move || Box::pin(async move {
        flag.store(true, Ordering::SeqCst);
    }));
    assert_eq!(x.wake(db).await.expect("wake"), Outcome::Writing { db });
    assert!(observed.load(Ordering::SeqCst));
}
