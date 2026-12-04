//! The adapter's lifecycle actions through `lifecycle_api::ControlLifecycle`, over one pool's nodes as the control
//! process reaches them: each action, a retried key, a reused key, a re-driven request, expiry, and each outcome
//! mapping.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use rtdb_adapter::LifecycleBackend;
use rtdb_adapter::proto::{self, Empty};
use rtdb_adapter::proto::refusal::{Gone, GoneCause, NameTaken, Reason, Redirect, Rescope};
use rtdb_directory::{Cell, Db, LossRecord, LossStage, NameRecord, NamedRecord, Pool, Registers, RetryId, SurvivingCut, Tier, now_ms};
use rtdb_logkeeper::log::memory::MemoryLog;
use rtdb_logkeeper::log::{Head, Log, WriterKey};

use super::{FakeStorage, Node, RESTORED, ROOT_CUT, created, cut_time_at, evidence, head, key, node, parked_checkpoint, pool, registers};
use crate::cell::edge::Control;
use crate::cell::seam::Fut;
use crate::cell::wire::{self, Act, Acted, Answered, LossStep};
use crate::lifecycle_api::{self, Acts, Caller, LifecycleApi, LifecycleOptions, LossClaim, RETRY_FOR};
use crate::peer::NodeRef;

/// The control process's acts, run on one node of the pool. `fail_after_acting` answers `Unavailable` after that many
/// acts ran, as a control process that crashed before recording does; `lose_seal_answer` does so after each loss seal.
struct Local {
    node: Node,
    fail_after_acting: AtomicUsize,
    lose_seal_answer: AtomicBool,
}

impl Acts for Local {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        Box::pin(async move {
            let acted = wire::run(&self.node.lifecycle, act.clone()).await?;
            #[allow(deprecated)] // Rust 1.94.1 exposes this operation as `fetch_update`.
            let lost_answer = self.fail_after_acting.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok()
                || (matches!(act, Act::DeclareLost { step: LossStep::Seal, .. }) && self.lose_seal_answer.load(Ordering::SeqCst));
            if lost_answer {
                return Err(rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.multi/peer-io", "lost the answer"));
            }
            Ok(acted)
        })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: WriterKey) -> Fut<'a, Option<NodeRef>> { Box::pin(async { Ok(None) }) }
}

/// A pool whose nodes answer one fixed outcome to every act.
struct Scripted(Answered);

impl Acts for Scripted {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, _act: &'a Act) -> Fut<'a, Acted> {
        let acted = Acted { outcome: self.0.clone(), kept: None, points: None, restored: None, cut_time_micros: None, surviving: None };
        Box::pin(async move { Ok(acted) })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: WriterKey) -> Fut<'a, Option<NodeRef>> {
        Box::pin(async { Ok(Some(NodeRef { node: "w".into(), addr: Some("w:7000".into()) })) })
    }
}

fn options() -> LifecycleOptions { LifecycleOptions { pool: Some(pool("p")), tier: Tier::Standard, ..Default::default() } }

fn local(registers: &Registers) -> (Arc<LifecycleApi>, Arc<Local>) {
    let storage = Arc::new(FakeStorage::default());
    let log: Arc<dyn Log> = Arc::new(MemoryLog::default().as_writer(key(1)));
    let local = Arc::new(Local { node: node(registers, &storage, vec![(pool("p"), log)], "x", key(1)), fail_after_acting: AtomicUsize::new(0), lose_seal_answer: AtomicBool::new(false) });
    (LifecycleApi::new(registers.clone(), Cell::new("c"), Arc::clone(&local) as Arc<dyn Acts>, options()), local)
}

fn retry_key(n: u8) -> Bytes { Bytes::from(vec![n; 16]) }

fn create(name: &str, key: u8) -> proto::CreateRequest {
    proto::CreateRequest { name: name.into(), retry_key: retry_key(key), window_micros: None }
}

fn db_of(wire: &[u8]) -> Db { Db(uuid::Uuid::from_slice(wire).expect("16 bytes")) }

fn gone_with(cause: GoneCause, pool: Option<&str>, database: Option<Db>) -> Reason {
    Reason::Gone(Gone {
        cause: cause.into(),
        rescope: Some(Rescope { pool: pool.map(str::to_owned), database_id: database.map(|db| Bytes::copy_from_slice(db.0.as_bytes())), surviving_prefix: None }),
    })
}

#[tokio::test]
async fn each_lifecycle_action_runs_through_the_backend() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");

    let created = backend.create(create("orders", 1)).await.expect("create");
    let orders = db_of(&created.database_id);
    // Parked on a root of its own: a database forks once it has one.
    super::parked_checkpoint(&local.node, orders).await;
    assert_eq!(registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders));
    assert_eq!(registers.named(&Cell::new("c"), orders).await.unwrap().unwrap().value.name, "orders");
    assert_eq!(registers.route(&Cell::new("c"), "orders").await.unwrap().unwrap().value.tier, Tier::Standard, "born at the API's tier");

    let forked = backend.fork(proto::ForkRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(2), child_name: "orders-copy".into(), at: 5, ..Default::default()
    }).await.expect("fork");
    let child = db_of(&forked.database_id);
    assert_eq!(forked.at, Some(proto::Cut { database_id: created.database_id.clone(), position: 5, time_micros: cut_time_at(5) }));
    assert_eq!(registers.name(&pool("p"), "orders-copy").await.unwrap().unwrap().value.serving(), Some(child));

    let restored = backend.restore(proto::RestoreRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(3), to_micros: 10,
        keep_undone: Some(proto::KeepUndone { keep_as: "orders-undone".into() }),
    }).await.expect("restore");
    assert_eq!(restored.restored, Some(proto::ChangesRestored { cap: Some(RESTORED.cap), at: Some(RESTORED.at), cap_time_micros: None }));
    let kept = db_of(restored.kept_database_id.as_deref().expect("kept"));
    assert_eq!(registers.name(&pool("p"), "orders-undone").await.unwrap().unwrap().value.serving(), Some(kept));
    assert_eq!(registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders), "restored in place");

    let dropped = backend.drop_database(proto::DropRequest { database_id: created.database_id.clone(), retry_key: retry_key(4) }).await.expect("drop");
    assert_eq!(dropped.database_id, created.database_id);
    let again = backend.drop_database(proto::DropRequest { database_id: created.database_id.clone(), retry_key: retry_key(5) }).await;
    assert_eq!(again, Err(rtdb_adapter::gone(GoneCause::Dropped)), "a new key finds it dropped");
}

#[tokio::test]
async fn a_retried_key_answers_the_same_outcome_and_makes_nothing_more() {
    let registers = registers();
    let (api, _) = local(&registers);
    let first = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let second = api.bind("alice").create(create("orders", 1)).await.expect("retry");
    assert_eq!(first, second, "the recorded outcome");
    // Another principal's equal key is its own record: a second create of the name, refused as taken.
    assert_eq!(api.bind("bob").create(create("orders", 1)).await, Err(Reason::NameTaken(NameTaken { name: "orders".into() })));
    assert_eq!(api.bind("alice").create(create("orders", 1)).await, Ok(first), "bob's refusal did not touch alice's record");
}

#[tokio::test]
async fn a_node_of_pool_q_is_refused_an_operation_on_a_pool_p_database() {
    let registers = registers();
    let (api, _) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let orders = db_of(&created.database_id);
    let other = api.bind_for(Caller::Pool(pool("q")), "alice");
    let drop = proto::DropRequest { database_id: created.database_id.clone(), retry_key: retry_key(2) };
    assert_eq!(other.drop_database(drop.clone()).await, Err(Reason::Forbidden(Empty {})));
    let fork = proto::ForkRequest { database_id: created.database_id.clone(), retry_key: retry_key(3), child_name: "copy".into(), at: 5, ..Default::default() };
    assert_eq!(other.fork(fork).await, Err(Reason::Forbidden(Empty {})));
    let restore = proto::RestoreRequest { database_id: created.database_id.clone(), retry_key: retry_key(4), to_micros: 10, keep_undone: None };
    assert_eq!(other.restore(restore).await, Err(Reason::Forbidden(Empty {})));
    assert_eq!(registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders), "nothing acted");
    assert!(registers.route(&Cell::new("c"), "copy").await.unwrap().is_none(), "nothing routed");

    let own = api.bind_for(Caller::Pool(pool("p")), "alice");
    own.drop_database(drop).await.expect("a node of the database's own pool drops it");
}

#[tokio::test]
async fn a_reused_key_with_another_request_is_refused() {
    let registers = registers();
    let (api, _) = local(&registers);
    let backend = api.bind("alice");
    backend.create(create("orders", 1)).await.expect("create");
    assert_eq!(backend.create(create("invoices", 1)).await, Err(Reason::KeyConflict(Empty {})));
    assert!(registers.name(&pool("p"), "invoices").await.unwrap().is_none(), "nothing acted");
}

#[tokio::test]
async fn an_unfinished_request_is_re_driven_with_its_planned_database() {
    let registers = registers();
    let (api, local) = local(&registers);
    local.fail_after_acting.store(1, Ordering::SeqCst);
    // The act ran and bound the name, but its answer was lost: undecided, so not recorded.
    assert_eq!(api.bind("alice").create(create("orders", 1)).await, Err(Reason::Unavailable(Empty {})));
    let bound = registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving().expect("bound");
    let retried = api.bind("alice").create(create("orders", 1)).await.expect("re-driven");
    assert_eq!(db_of(&retried.database_id), bound, "the retry finished its own attempt, not another database");
}

#[tokio::test]
async fn a_fork_receipt_carries_the_parent_cut_time_on_every_retry() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    super::parked_checkpoint(&local.node, db_of(&created.database_id)).await;
    let fork = |key: u8, name: &str| proto::ForkRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(key), child_name: name.into(), at: 7, ..Default::default()
    };
    let parent_cut = Some(proto::Cut { database_id: created.database_id.clone(), position: 7, time_micros: cut_time_at(7) });

    let first = api.bind("alice").fork(fork(2, "copy")).await.expect("fork");
    assert_eq!(first.at, parent_cut);
    assert_eq!(api.bind("alice").fork(fork(2, "copy")).await, Ok(first), "the recorded receipt");

    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(api.bind("alice").fork(fork(3, "other")).await, Err(Reason::Unavailable(Empty {})));
    let redriven = api.bind("alice").fork(fork(3, "other")).await.expect("re-driven");
    assert_eq!(redriven.at, parent_cut, "a re-driven fork reads the same cut");
}

#[tokio::test]
async fn a_fork_decision_outlives_its_retry_timer_and_replays_without_acting() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    super::parked_checkpoint(&local.node, db_of(&created.database_id)).await;
    let fork = |key: u8, name: &str, mode: proto::LifecycleMode| proto::ForkRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(key), child_name: name.into(), at: 7, mode: mode.into(),
    };
    let (order, replay) = (proto::LifecycleMode::Order, proto::LifecycleMode::ReplayOnly);

    assert_eq!(api.bind("alice").fork(fork(2, "copy", replay)).await, Err(Reason::NoDecision(Empty {})));
    assert!(registers.name(&pool("p"), "copy").await.unwrap().is_none(), "a replay acts on nothing");
    let forked = api.bind("alice").fork(fork(2, "copy", order)).await.expect("fork");
    assert_eq!(api.bind("alice").fork(fork(2, "copy", replay)).await, Ok(forked.clone()));
    assert_eq!(api.bind("alice").fork(fork(2, "elsewhere", replay)).await, Err(Reason::KeyConflict(Empty {})), "a different decision");
    assert_eq!(api.bind("bob").fork(fork(2, "copy", replay)).await, Err(Reason::NoDecision(Empty {})), "keys are per principal");

    let later = now_ms() + crate::cell::lifecycle::millis(RETRY_FOR) + 1;
    assert_eq!(api.expire_due(later).await.unwrap(), 2, "the create's timer and the fork's");
    assert_eq!(api.bind("alice").fork(fork(2, "copy", replay)).await, Ok(forked.clone()), "the decision outlives its timer");
    assert_eq!(api.bind("alice").fork(fork(2, "copy", order)).await, Ok(forked), "an ordered retry answers it too");
    assert_eq!(api.bind("alice").create(create("orders", 1)).await.map(|_| ()), Err(Reason::NameTaken(NameTaken { name: "orders".into() })),
        "a create's record expired");

    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(api.bind("alice").fork(fork(3, "other", order)).await, Err(Reason::Unavailable(Empty {})));
    assert_eq!(api.bind("alice").fork(fork(3, "other", replay)).await, Err(Reason::Unavailable(Empty {})),
        "an attempt that may have acted is not a missing decision");
    let unknown = proto::ForkRequest { mode: 9, ..fork(4, "third", order) };
    assert_eq!(api.bind("alice").fork(unknown).await, Err(Reason::Unsupported(rtdb_adapter::proto::refusal::Unsupported { feature: "mode".into() })));
}

#[tokio::test]
async fn a_fork_decision_lives_until_its_child_is_dropped() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    super::parked_checkpoint(&local.node, db_of(&created.database_id)).await;
    let fork = |mode: proto::LifecycleMode| proto::ForkRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(2), child_name: "copy".into(), at: 7, mode: mode.into(),
    };
    let forked = api.bind("alice").fork(fork(proto::LifecycleMode::Order)).await.expect("fork");
    let child = db_of(&forked.database_id);
    let id = RetryId::new("alice", &retry_key(2));
    assert_eq!(registers.named(&Cell::new("c"), child).await.unwrap().unwrap().value.fork_decision, Some(id.clone()));

    api.bind("alice").drop_database(drop_request(child, 3)).await.expect("drop the child");
    assert!(registers.retry(&Cell::new("c"), &id).await.unwrap().is_none(), "the child's drop deletes its decision");
    assert_eq!(api.bind("alice").fork(fork(proto::LifecycleMode::ReplayOnly)).await, Err(Reason::NoDecision(Empty {})),
        "the key holds no decision once the child is gone");
}

#[tokio::test]
async fn retry_records_expire_by_their_timer() {
    let registers = registers();
    let (api, _) = local(&registers);
    api.bind("alice").create(create("orders", 1)).await.expect("create");
    let id = RetryId::new("alice", &retry_key(1));
    assert!(registers.retry(&Cell::new("c"), &id).await.unwrap().is_some());
    assert_eq!(api.expire_due(now_ms()).await.unwrap(), 0, "not due yet");
    let later = now_ms() + crate::cell::lifecycle::millis(RETRY_FOR) + 1;
    assert_eq!(api.expire_due(later).await.unwrap(), 1);
    assert!(registers.retry(&Cell::new("c"), &id).await.unwrap().is_none());
    // The key is free again: another request under it acts.
    api.bind("alice").create(create("invoices", 1)).await.expect("a new request under an expired key");
}

/// A database named `n` in pool `p`, bound to `db`, as the registers resolve an adapter id.
async fn bound(registers: &Registers, db: Db) {
    Control { registers: registers.clone(), cell: Cell::new("c") }.route_new("n", &pool("p"), Tier::Standard).await.unwrap();
    registers.put_named(&Cell::new("c"), db, None, &NamedRecord::new("n")).await.unwrap();
    registers.put_name(&pool("p"), "n", None, &NameRecord::bound(db)).await.unwrap();
}

fn scripted(registers: &Registers, outcome: Answered) -> Arc<LifecycleApi> {
    LifecycleApi::new(registers.clone(), Cell::new("c"), Arc::new(Scripted(outcome)), options())
}

fn drop_request(db: Db, key: u8) -> proto::DropRequest {
    proto::DropRequest { database_id: Bytes::copy_from_slice(db.0.as_bytes()), retry_key: retry_key(key) }
}

#[tokio::test]
async fn outcomes_map_to_the_adapters_refusals() {
    let registers = registers();
    let db = Db(uuid::Uuid::from_u128(1));
    bound(&registers, db).await;

    // Created is Created.
    let created = Db(uuid::Uuid::from_u128(9));
    let api = scripted(&registers, Answered::Created { db: created });
    let answer = api.bind("a").create(create("m", 1)).await.expect("created");
    assert_eq!(db_of(&answer.database_id), created);

    // Redirect{writer} is Redirect to the writer's member.
    let api = scripted(&registers, Answered::Redirect { writer: crate::cell::edge::writer_digest(key(2)) });
    assert_eq!(api.bind("a").drop_database(drop_request(db, 2)).await,
        Err(Reason::Redirect(Redirect { node: Some("w".into()), addr: Some("w:7000".into()) })));

    // Elsewhere{pool} is Gone{MOVED, rescope.pool}.
    let api = scripted(&registers, Answered::Elsewhere { pool: Pool::new("b") });
    assert_eq!(api.bind("a").drop_database(drop_request(db, 3)).await, Err(gone_with(GoneCause::Moved, Some("b"), None)));

    // Gone, with the name dropped, is Gone{DROPPED}.
    let observed = registers.name(&pool("p"), "n").await.unwrap();
    registers.put_name(&pool("p"), "n", observed.as_ref(), &NameRecord::Dropped { db }).await.unwrap();
    let api = scripted(&registers, Answered::Gone);
    assert_eq!(api.bind("a").drop_database(drop_request(db, 4)).await, Err(Reason::Gone(Gone { cause: GoneCause::Dropped.into(), rescope: None })));

    // A declared loss: `named/` keeps the loss, so the lost database is Gone{LOST} to the successor, with the prefix they
    // share, even once the name binds another database.
    let lost = Db(uuid::Uuid::from_u128(2));
    let successor = Db(uuid::Uuid::from_u128(3));
    let cell = Cell::new("c");
    let surviving = SurvivingCut { position: 9, time_micros: Some(900) };
    Control { registers: registers.clone(), cell: cell.clone() }.route_new("l", &pool("p"), Tier::Standard).await.unwrap();
    registers.put_name(&pool("p"), "l", None, &NameRecord::bound(successor)).await.unwrap();
    let loss = LossRecord { successor, surviving, stage: LossStage::Decided };
    registers.put_named(&cell, lost, None, &NamedRecord { loss: Some(loss), ..NamedRecord::new("l") }).await.unwrap();
    let lost_to = Err(Reason::Gone(Gone {
        cause: GoneCause::Lost.into(),
        rescope: Some(Rescope {
            pool: None,
            database_id: Some(Bytes::copy_from_slice(successor.0.as_bytes())),
            surviving_prefix: Some(proto::Cut { database_id: Bytes::copy_from_slice(lost.0.as_bytes()), position: 9, time_micros: Some(900) }),
        }),
    }));
    assert_eq!(api.bind("a").drop_database(drop_request(lost, 5)).await, lost_to);
    let observed = registers.name(&pool("p"), "l").await.unwrap();
    registers.put_name(&pool("p"), "l", observed.as_ref(), &NameRecord::bound(Db(uuid::Uuid::from_u128(4)))).await.unwrap();
    assert_eq!(api.bind("a").drop_database(drop_request(lost, 7)).await, lost_to, "the loss outlives the name's next binding");

    // An id no `named/` record knows is Gone with no cause.
    assert_eq!(api.bind("a").drop_database(drop_request(Db(uuid::Uuid::from_u128(77)), 6)).await,
        Err(Reason::Gone(Gone { cause: GoneCause::Unspecified.into(), rescope: None })));
}

#[tokio::test]
async fn a_crash_between_the_bind_and_named_then_a_rebind_never_answers_the_old_id_with_the_name() {
    let registers = registers();
    let (api, local) = local(&registers);
    let cell = Cell::new("c");
    local.fail_after_acting.store(1, Ordering::SeqCst);
    // The name bound D, and the control process "crashed" before `named/` was written.
    assert_eq!(api.bind("alice").create(create("orders", 1)).await, Err(Reason::Unavailable(Empty {})));
    let old = registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving().expect("bound");
    assert!(registers.named(&cell, old).await.unwrap().is_none(), "named/ follows the bind, and the crash came between");
    // The name is dropped and rebound to D′ outside the API.
    local.node.lifecycle.drop_name("orders").await.expect("drop");
    let rebound = match local.node.lifecycle.create("orders", rtdb_db::DEFAULT_HISTORY_WINDOW).await.expect("create") {
        crate::cell::lifecycle::Outcome::Created { db } => db,
        other => panic!("create answered {other:?}"),
    };
    let id = Bytes::copy_from_slice(old.0.as_bytes());
    assert_eq!(api.bind("bob").drop_database(drop_request(old, 2)).await, Err(Reason::Gone(Gone { cause: GoneCause::Unspecified.into(), rescope: None })));
    // Even a stale hint naming D (as a crash in another order would leave) never resolves D to the name.
    registers.put_named(&cell, old, None, &NamedRecord::new("orders")).await.unwrap();
    assert_eq!(api.bind("bob").drop_database(drop_request(old, 3)).await, Err(gone_with(GoneCause::Rebound, None, Some(rebound))));
    let fork = proto::ForkRequest { database_id: id, retry_key: retry_key(4), child_name: "copy".into(), at: 1, ..Default::default() };
    assert_eq!(api.bind("bob").fork(fork).await, Err(gone_with(GoneCause::Rebound, None, Some(rebound))));
    assert_eq!(registers.name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(rebound), "D′ untouched");
    assert!(registers.name(&pool("p"), "copy").await.unwrap().is_none());
    // A named/ write for a database its name does not bind writes nothing.
    let stray = Db(uuid::Uuid::from_u128(42));
    crate::lifecycle_api::name_database(&registers, &cell, &pool("p"), stray, "orders").await.unwrap();
    assert!(registers.named(&cell, stray).await.unwrap().is_none());
}

#[tokio::test]
async fn a_stale_named_entry_after_a_drop_answers_dropped() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let db = db_of(&created.database_id);
    assert_eq!(registers.named(&Cell::new("c"), db).await.unwrap().unwrap().value.name, "orders");
    // Dropped outside the API: the hint stays.
    local.node.lifecycle.drop_name("orders").await.expect("drop");
    let restore = proto::RestoreRequest { database_id: created.database_id.clone(), retry_key: retry_key(2), to_micros: 1, keep_undone: None };
    assert_eq!(api.bind("alice").restore(restore).await, Err(rtdb_adapter::gone(GoneCause::Dropped)));
    assert_eq!(api.bind("alice").drop_database(drop_request(db, 3)).await, Err(rtdb_adapter::gone(GoneCause::Dropped)));
}

#[tokio::test]
async fn a_loss_sealed_before_a_crash_answers_lost_with_its_prefix_and_a_retry_decides_it() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let (p, cell) = (pool("p"), Cell::new("c"));
    let shared = MemoryLog::default();
    let x = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(1))) as Arc<dyn Log>)], "x", key(1));
    let o = node(&registers, &storage, vec![(p.clone(), Arc::new(shared.as_writer(key(3))) as Arc<dyn Log>)], "o", key(3));
    Control { registers: registers.clone(), cell: cell.clone() }.route_new("n", &p, Tier::Standard).await.unwrap();
    let db = created(&x, "n").await;
    registers.put_named(&cell, db, None, &NamedRecord::new("n")).await.unwrap();
    parked_checkpoint(&x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), crate::cell::lifecycle::Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&o.log, db).await.head else { panic!("awake") };
    shared.silence(key(1));
    shared.lose_quorum(genesis.id());
    let claim = LossClaim {
        keepers: genesis.members[..2].iter().map(|member| format!("{:x}", member.keeper.0)).collect(),
        terminated: evidence().terminated, statement: evidence().statement, confirmed: true,
    };
    let local = Arc::new(Local { node: o, fail_after_acting: AtomicUsize::new(0), lose_seal_answer: AtomicBool::new(true) });
    let api = LifecycleApi::new(registers.clone(), cell.clone(), Arc::clone(&local) as Arc<dyn Acts>, options());

    let crashed = lifecycle_api::declare_loss(&registers, &cell, local.as_ref(), &p, "n", &claim).await.unwrap_err();
    assert_eq!(crashed.code, "rtdb.multi/peer-io", "the seal ran, and its answer was lost");
    let pending = registers.named(&cell, db).await.unwrap().unwrap().value.loss.expect("recorded before the seal");
    assert_eq!((pending.stage, pending.surviving), (LossStage::Pending, ROOT_CUT));
    assert!(matches!(head(&local.node.log, db).await.head, Head::End { lost: true, .. }), "sealed");
    let lost_to = Err(Reason::Gone(Gone {
        cause: GoneCause::Lost.into(),
        rescope: Some(Rescope {
            pool: None,
            database_id: Some(Bytes::copy_from_slice(pending.successor.0.as_bytes())),
            surviving_prefix: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(db.0.as_bytes()),
                position: ROOT_CUT.position,
                time_micros: ROOT_CUT.time_micros,
            }),
        }),
    }));
    assert_eq!(api.bind("a").drop_database(drop_request(db, 1)).await, lost_to, "a pending loss the name reached is LOST");

    local.lose_seal_answer.store(false, Ordering::SeqCst);
    let retried = lifecycle_api::declare_loss(&registers, &cell, local.as_ref(), &p, "n", &claim).await.expect("retried");
    assert_eq!(retried, crate::cell::lifecycle::Outcome::Created { db: pending.successor }, "the same successor, not another");
    let decided = registers.named(&cell, db).await.unwrap().unwrap().value.loss.expect("kept");
    assert_eq!(decided, LossRecord { stage: LossStage::Decided, ..pending });
    assert_eq!(registers.named(&cell, pending.successor).await.unwrap().unwrap().value.succeeds, Some(db));
    assert_eq!(api.bind("a").drop_database(drop_request(db, 2)).await, lost_to, "the same answer once decided");
}
