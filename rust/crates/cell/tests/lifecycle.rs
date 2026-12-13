#![recursion_limit = "256"]

//! Gate tests over the cell fixture (`LifecycleActs`, `Seats`, `NodeHeads`, `PoolHeads`, `DueRunner`)
//! with hooked in-memory Logkeeper logs.

#[allow(dead_code)]
mod support;

use rtdb_value::coord::HOME_OWNER;
use rtdb_store::ObjectRead;
use support::cell::*;

use std::sync::atomic::{AtomicBool, Ordering};

use logkeeper_contract::{EndCause, Refusal};
use rtdb_cell::due::DuePurpose;
use rtdb_cell::lifecycle::desk::{
    ActDispatcher, AllowAuthorized, CallerScope, DropScope, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer,
    LifecycleRequest,
};
use rtdb_cell::records::{DropRecord, HistoryPolicy, NameRecord, ReceiptKey, RouteGeneration};
use rtdb_cell::routing::{CellRouter as Edge, Next as EdgeNext, RouteControl as Control};
use rtdb_cell::standing::{ExpectedHead, SuspensionId};

async fn created(node: &Node, name: &str) -> Db {
    node.create(name, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.expect("create")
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
    let db = created(&x, "n").await;

    let rival = Arc::clone(&x.acts);
    hooked.before_seal(move || Box::pin(async move {
        assert_eq!(rival.wake(db, false, SeatKind::Serving).await.expect("x wakes"), Outcome::Writing { db });
    }));
    assert_eq!(y.wake(db, false).await.expect("y wakes"), Outcome::Redirect { writer: key(1) });
    let current = head(&x.log, db).await;
    assert!(matches!(current.value, Head::Hot { writer, .. } if writer == key(1)));
    assert_eq!(current.version, HeadVersion(2), "exactly one seal won");
    assert!(x.seats.held(db).is_some());
    assert!(y.seats.held(db).is_none());
}

// -------------------------------------------------------------------------------------------------
// Gate 2: a pool move rehomes the checkpoint in its single head

fn one_cell_ca() -> (SharedLog, SharedLog) {
    let a = SharedLog::default();
    let b = a.sharing();
    (a, b)
}

struct MoveDispatch {
    source: Arc<LifecycleActs>,
    destination: Arc<LifecycleActs>,
    source_log: PoolLog,
    parked: Mutex<Option<Versioned<Head>>>,
    after_prepare: Box<dyn Fn() + Send + Sync>,
}

#[async_trait::async_trait]
impl ActDispatcher for MoveDispatch {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        let acts = if pool == self.source.pool() { &self.source } else { &self.destination };
        let prepared = match &act {
            LifecycleAct::MovePool { db, .. } => Some(*db),
            _ => None,
        };
        let result = acts.act(act).await?;
        if let Some(db) = prepared {
            let observed = head(&self.source_log, db).await;
            *self.parked.lock() = Some(observed);
            (self.after_prepare)();
        }
        Ok(result)
    }

    async fn read(&self, _: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}");
    }
}

async fn run_move(
    registers: &Registers, source: &Node, destination: &Node, name: DatabaseName, db: Db,
    after_prepare: impl Fn() + Send + Sync + 'static,
) -> Result<(LifecycleOutcome, Versioned<Head>)> {
    let records = registers.control_records();
    for pool in [source.acts.pool(), destination.acts.pool()] {
        records.bind_pool_domain(pool, &rtdb_store::register::Domain::new("one")).await?;
    }
    let dispatch = Arc::new(MoveDispatch {
        source: source.acts.clone(), destination: destination.acts.clone(), source_log: source.log.clone(),
        parked: Mutex::new(None), after_prepare: Box::new(after_prepare),
    });
    let desk = LifecycleDesk::new(source.acts.cell().clone(), records, HistoryPolicy::default(), 30_000,
        Arc::new(AllowAuthorized), dispatch.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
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
    let (log_a, log_b) = one_cell_ca();
    let x = node(&registers, &storage, vec![
        (a.clone(), log_a.as_writer(key(1))),
        (b.clone(), log_b.as_writer(key(1))),
    ], "x", key(1));
    let y = node(&registers, &storage, vec![
        (b.clone(), log_b.as_writer(key(2))),
        (a.clone(), log_a.as_writer(key(2))),
    ], "y", key(2));
    let name = DatabaseName::parse("n").unwrap();
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    let (outcome, parked) = run_move(&registers, &x, &y, name, db, || {}).await.expect("move");
    assert!(matches!(
        outcome,
        LifecycleOutcome::PoolMoved { database, to_pool, route_generation: RouteGeneration(2), .. } if database == db && to_pool == b
    ));

    let adopted = head(&y.log, db).await;
    assert_eq!(adopted.pool, pool_id(&b).expect("pool"));
    assert_eq!(adopted.value, parked.value);
    assert_eq!(head(&x.log, db).await, adopted);
    assert_eq!(adopted.version, HeadVersion(parked.version.0 + 1));
    assert!(matches!(
        registers.control_records().name(&a, "n").await.expect("name").map(|n| n.value),
        Some(NameRecord::Moved { pool, .. }) if pool == b
    ));
    assert_eq!(
        registers.control_records().name(&b, "n").await.expect("name").and_then(|n| n.value.serving()),
        Some(db)
    );
    assert_eq!(x.wake(db, false).await.expect("wake in A"), Outcome::Elsewhere { pool: b.clone() });
    assert_eq!(y.wake(db, false).await.expect("wake in B"), Outcome::Writing { db });
}

// -------------------------------------------------------------------------------------------------
// Gate 3: forged head certificates are refused before any CAS or adoption

#[tokio::test]
async fn a_parked_move_with_a_forged_certificate_is_refused_before_adoption() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (a, b) = (pool("a"), pool("b"));
    let (log_a, log_b) = one_cell_ca();
    let x = node(&registers, &storage, vec![
        (a.clone(), log_a.as_writer(key(1))),
        (b.clone(), log_b.as_writer(key(1))),
    ], "x", key(1));
    let forged_a = log_a.as_writer(key(2));
    let y = node(&registers, &storage, vec![
        (b.clone(), log_b.as_writer(key(2))),
        (a.clone(), forged_a.clone()),
    ], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let name = DatabaseName::parse("n").unwrap();
    let refused = run_move(&registers, &x, &y, name, db, move || forged_a.forge(forged_signature)).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/fence-certificate");
    assert_eq!(y.db(db).head().await.unwrap().pool, pool_id(&a).unwrap());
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
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    x.acts.park(db).await.expect("park");
    let parked = head(&x.log, db).await;
    forged.forge(forged_minority);

    assert_eq!(y.wake(db, false).await.unwrap_err().code.name, "rtdb/fence-certificate");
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
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    let name = DatabaseName::parse("n").unwrap();
    let record = DropRecord { unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, origin: Default::default() };
    let outcome = x.acts.drop_database(db, &name, record, DropScope::Ordinary).await.expect("drop");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
    assert!(matches!(head(&x.log, db).await.value, Head::End { cause: EndCause::Terminal { .. }, .. }));
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_some());

    let records = registers.control_records();
    let key = records.due_report_key(&p, db).unwrap();
    let report = records.due_reports().read(&key).await.unwrap().expect("due report").value;
    assert!(report.set.entries.iter().any(|purpose| matches!(purpose, DuePurpose::Dispose { .. })));
}

/// §2.10-H.19 U7 (HC7): an End is refused, retryable `hold-draining`, while the family slot holds an instance its database
/// issued, and goes through once that instance is removed. GUESSED fixture: a created database's birth record names it the
/// founder of its own family, so its slot is keyed by its own id.
#[tokio::test]
async fn a_drop_waits_while_an_instance_its_database_issued_stands() {
    use rtdb_format::log_record::scope::{FreezeAttempt};
    use rtdb_unit_store::crypt::lineage::hold_fence::{HoldFence, HoldOpen};

    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    let store = storage.unit_store();
    let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
    let hold = HoldFence::hold(db.0, db.0, [2; 32], attempt, Default::default());
    let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the instance opens") };

    let name = DatabaseName::parse("n").unwrap();
    let record = || DropRecord { unreadable_by_micros: wall_millis() * 1_000 + 60_000_000, origin: Default::default() };
    let refused = x.acts.drop_database(db, &name, record(), DropScope::Ordinary).await.expect_err("End with a live instance");
    assert!(refused.message.as_deref().is_some_and(|message| message.starts_with("hold-draining")), "{refused:?}");
    assert!(registers.control_records().dropped(&p, db).await.unwrap().is_none(), "nothing of the End was sealed");

    hold.close(&store).await.unwrap();
    let outcome = x.acts.drop_database(db, &name, record(), DropScope::Ordinary).await.expect("drop once drained");
    assert!(matches!(outcome, LifecycleOutcome::Dropped { database, .. } if database == db));
}

// -------------------------------------------------------------------------------------------------
// Gate 5: a stale ring redirects to the writer

#[tokio::test]
async fn another_pool_cannot_replace_an_unfinished_lifecycle_route() {
    let registers = registers();
    let cell = Cell::new("c");
    let routes = Control { registers: registers.clone(), cell: cell.clone() };
    let (a, b) = (pool("a"), pool("b"));
    let db = Db(uuid::Uuid::from_u128(1));
    routes.registers.control_records().claim_route(&routes.cell, "orders", &a, db, true).await.unwrap();
    assert_eq!(routes.registers.control_records().claim_route(&routes.cell, "orders", &b, db, false).await.unwrap_err().code.name, "rtdb/name-taken");
    assert_eq!(registers.control_records().read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, a);
}

#[tokio::test]
async fn a_request_sent_by_a_stale_ring_is_redirected_to_the_writer() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(2)))], "y", key(2));
    advertise(&registers, &p, "x", key(1)).await;
    let control = Control { registers: registers.clone(), cell: Cell::new("c") };
    let db = created(&x, "n").await;
    let wall = rtdb_effects::system::wall();
    let edge = Edge::new(registers.clone(), Cell::new("c"), Duration::from_secs(60), None, Arc::clone(&wall));
    let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
    let client = rtdb_cell::membership::MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), "c", authority.trust()).unwrap();
    edge.membership().refresh_node(&registers, &client, &p, &NodeId::new("x"), wall.as_ref(), Duration::from_secs(10), false).await.unwrap();

    let resolved = edge.resolve("n").await.expect("resolve");
    assert_eq!(resolved.candidates.iter().map(|candidate| candidate.key.node.as_str()).collect::<Vec<_>>(), vec!["x"]);

    advertise(&registers, &p, "y", key(2)).await;
    assert_eq!(y.wake(db, false).await.expect("y wakes"), Outcome::Writing { db });
    let answer = x.wake(db, false).await.expect("x answers");
    assert_eq!(answer, Outcome::Redirect { writer: key(2) });
    let EdgeNext::To(writer) = edge.follow("n", &p, db, &answer).await.expect("follow") else {
        panic!("no redirect");
    };
    assert_eq!(writer.key.node.as_str(), "y");
    assert_eq!(writer.record.addr(), "y:7000");
    assert_eq!(edge.ring(&p, db)[0].key.node.as_str(), "y", "the cache now leads with the writer");
}

// -------------------------------------------------------------------------------------------------
// Gate 6: suspend parks, blocks serving wakes, moves pools suspended, and resumes cleanly

#[tokio::test]
async fn a_suspended_database_refuses_serving_wakes_and_resumes_at_its_head() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let shared = SharedLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), shared.as_writer(key(1)))], "x", key(1));
    let y = node(&registers, &storage, vec![(p, shared.as_writer(key(2)))], "y", key(2));
    let db = created(&x, "n").await;
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });

    let writer_epoch = head(&x.log, db).await.version.0;
    let identity = SuspensionId { database_id: db.0, writer_epoch, retry_key: vec![7; 16] };
    let parked_due = x.acts.heads().derive(db, rtdb_cell::due::Disposition::Parked).await.expect("derive");
    let suspended = x.acts.suspend(db, identity.clone(), parked_due).await.expect("suspend");
    let LifecycleOutcome::Suspended { identity: id, cut } = suspended else { panic!("expected suspended") };
    assert_eq!(id, identity);
    assert!(matches!(head(&x.log, db).await.value, Head::Cold(..)));
    assert!(x.seats.held(db).is_none());

    let refused = y.wake(db, false).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    assert!(y.seats.held(db).is_none());

    let serving_due = x.acts.heads().derive(db, rtdb_cell::due::Disposition::Serving).await.expect("derive");
    let expected = ExpectedHead { position: cut.head_position, version: cut.head_version };
    let resumed = x.acts.resume(db, expected, serving_due).await.expect("resume");
    assert!(matches!(resumed, LifecycleOutcome::Resumed { identity: id, .. } if id == identity));
    assert_eq!(y.wake(db, false).await.expect("wake after resume"), Outcome::Writing { db });
}

#[tokio::test]
async fn before_seal_hook_runs_once_per_seal() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let p = pool("p");
    let hooked = SharedLog::default().as_writer(key(1));
    let x = node(&registers, &storage, vec![(p, hooked.clone())], "x", key(1));
    let db = created(&x, "n").await;
    let observed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&observed);
    hooked.before_seal(move || Box::pin(async move {
        flag.store(true, Ordering::SeqCst);
    }));
    assert_eq!(x.wake(db, false).await.expect("wake"), Outcome::Writing { db });
    assert!(observed.load(Ordering::SeqCst));
}
