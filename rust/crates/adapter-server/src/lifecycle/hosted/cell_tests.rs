//! The adapter's lifecycle actions through `BoundLifecycle`, over one pool's nodes as the control
//! process reaches them: each action, a retried key, a reused key, a re-driven request, expiry, and each outcome
//! mapping.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

use bytes::Bytes;
use crate::protocol::{LifecycleBackend, SuspensionRead};
use crate::protocol::proto::{self, Empty};
use crate::protocol::proto::refusal::{
    Gone, GoneCause, LimitExceeded, LimitKind, Reason, Redirect, Rescope, Unsupported,
};
use rtdb_format::source::CredentialRef;
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_cell::registers::{Registers};
use rtdb_store::{ObjectStore, PutOutcome};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_identity::{Clock as _, SystemClock};
use rtdb_cell::registers::retry::{RetryId, RetryRecord};
use rtdb_store::directory::registers::named::{LossRecord, LossStage, NamedRecord, SurvivingCut};
use rtdb_cell::registers::name::NameRecord;
use rtdb_cell::registers::route::{RouteRecord, Tier};
use logkeeper_contract::{EndCause, Head, KeyDigest};

use rtdb_cell::seam::SourceDeclaration;
use rtdb_testkit::cell::{self, AppliedSourceCommand, BoundSource, FakeStorage, Node, SharedLog, UNREGISTERED_SOURCE_KIND, ROOT_CUT, cut_time_at, evidence, head, key, node, parked_checkpoint, pool, registers};
use rtdb_cell::edge::{Control, writer_digest};
use rtdb_cell::seam::Fut;
use rtdb_cell::wire::{self, Act, Acted, Answered, LossStep};
use super::LifecycleApi;
use rtdb_cell::lifecycle_directory::{Caller, LifecycleOptions};
use rtdb_cell::control::RETRY_FOR;
use crate::lifecycle::{Done, Request, erasure_proof};
use rtdb_cell::control::{Acts, LossClaim, declare_loss, drop_named};
use prost::Message;
use rtdb_native_api::admin::v1 as admin;
use rtdb_cell::peer::NodeRef;

fn take_lost_answer(remaining: &AtomicUsize) -> bool {
    let mut count = remaining.load(Ordering::SeqCst);
    while let Some(next) = count.checked_sub(1) {
        match remaining.compare_exchange_weak(count, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(observed) => count = observed,
        }
    }
    false
}

/// The control process's acts, run on one node of the pool. `fail_after_acting` answers `Unavailable` after that many
/// acts ran, as a control process that crashed before recording does; `seal_fault` injects a [`SealFault`] into each
/// loss seal.
struct Local {
    node: Node,
    fail_after_acting: AtomicUsize,
    seal_fault: AtomicU8,
}

/// What a [`Local`] does to a loss seal act.
#[derive(Clone, Copy)]
#[repr(u8)]
enum SealFault {
    None,
    /// The seal runs, and its answer is lost: a crash after the seal.
    LoseAnswer,
    /// The seal never runs: a crash after the pending record.
    Crash,
    /// `D′`'s `fork` timer fires first and ends it.
    EndSuccessorFirst,
}

impl Local {
    fn on(node: Node, fault: SealFault) -> Arc<Self> {
        Arc::new(Self { node, fail_after_acting: AtomicUsize::new(0), seal_fault: AtomicU8::new(fault as u8) })
    }

    fn fault(&self, fault: SealFault) { self.seal_fault.store(fault as u8, Ordering::SeqCst) }
}

impl Acts for Local {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        Box::pin(async move {
            let fault = match act {
                Act::DeclareLost { step: LossStep::Seal, .. } => self.seal_fault.load(Ordering::SeqCst),
                _ => SealFault::None as u8,
            };
            let unavailable = || rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/peer-io", "lost the answer");
            if fault == SealFault::Crash as u8 { return Err(unavailable()); }
            if let (true, Act::DeclareLost { name, successor, .. }) = (fault == SealFault::EndSuccessorFirst as u8, act) {
                self.node.lifecycle.end_unbound(*successor, Some(name)).await?;
            }
            let acted = wire::run(&self.node.lifecycle, act.clone()).await?;
            let lost_answer = !matches!(act, Act::CheckUnclaimed { .. } | Act::ReadForkTime)
                && take_lost_answer(&self.fail_after_acting) || fault == SealFault::LoseAnswer as u8;
            if lost_answer {
                return Err(rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/peer-io", "lost the answer"));
            }
            Ok(acted)
        })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: KeyDigest) -> Fut<'a, Option<NodeRef>> { Box::pin(async { Ok(None) }) }
}

/// A pool whose nodes answer one fixed outcome to every act.
struct Scripted(Answered);

impl Acts for Scripted {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, _act: &'a Act) -> Fut<'a, Acted> {
        let acted = Acted { outcome: self.0.clone(), kept: None, points: None, restored: None, restore_to: None, cut_time_micros: None, surviving: None, bound_at: None, terminal: None, sealed: None, suspension: None, scope: None, fork_time_micros: None, undone: None };
        Box::pin(async move { Ok(acted) })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: KeyDigest) -> Fut<'a, Option<NodeRef>> {
        Box::pin(async { Ok(Some(NodeRef { node: "w".into(), addr: Some("w:7000".into()) })) })
    }
}

fn options() -> LifecycleOptions { LifecycleOptions { pool: Some(pool("p")), tier: Tier::Standard, ..Default::default() } }

fn local(registers: &Registers) -> (Arc<LifecycleApi>, Arc<Local>) {
    let (api, local, _) = local_with_storage(registers);
    (api, local)
}

struct NodeRegisters(Arc<MemoryStore>);

impl NodeRegisters {
    fn protect(key: &str) -> rtdb_store::error::Result<()> {
        if key.starts_with("route/") || key.starts_with("named/") {
            return Err(rtdb_store::error::Error::PermissionDenied {
                key: key.to_owned(), message: "The pool role can only create route and birth records".into(),
            });
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ObjectStore for NodeRegisters {
    async fn get_tagged(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> { self.0.get_tagged(key).await }

    async fn put_if(&self, key: &rtdb_store::key::ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition) -> rtdb_store::error::Result<rtdb_store::PutOutcome> {
        if condition != rtdb_store::Condition::Absent { Self::protect(key.as_str())?; }
        self.0.put_if(key, bytes, condition).await
    }

    async fn delete(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<()> {
        Self::protect(key.as_str())?;
        self.0.delete(key).await
    }

    async fn delete_tagged(&self, key: &rtdb_store::key::ObjectKey, tag: &rtdb_store::Tag) -> rtdb_store::error::Result<bool> {
        Self::protect(key.as_str())?;
        self.0.delete_tagged(key, tag).await
    }

    async fn list(&self, prefix: Option<&rtdb_store::key::ObjectKey>) -> rtdb_store::error::Result<Vec<rtdb_store::StoredObject>> {
        self.0.list(prefix).await
    }
    async fn head(&self, key: &rtdb_store::key::ObjectKey) -> rtdb_store::error::Result<rtdb_store::StoredObject> { self.0.head(key).await }
    async fn read_object(&self, key: &rtdb_store::key::ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_store::error::Result<bytes::Bytes> { self.0.read_object(key, read).await }
    async fn put_file(&self, key: &rtdb_store::key::ObjectKey, file: &std::path::Path) -> rtdb_store::error::Result<()> { self.0.put_file(key, file).await }
}

/// [`local`], with the storage double its node writes through.
fn local_with_storage(registers: &Registers) -> (Arc<LifecycleApi>, Arc<Local>, Arc<FakeStorage>) {
    local_with_feed(registers, None)
}

fn local_with_feed(registers: &Registers, feed: Option<Arc<rtdb_log::head_feed::HeadFeed>>) -> (Arc<LifecycleApi>, Arc<Local>, Arc<FakeStorage>) {
    let storage = Arc::new(FakeStorage::default());
    let log = SharedLog::default().as_writer(key(1));
    let node = cell::node_with_head_feed(registers, &storage, vec![(pool("p"), log)], "x", key(1), feed);
    let local = Local::on(node, SealFault::None);
    (LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::clone(&local) as Arc<dyn Acts>, options(), &rtdb_testkit::TestHostClock), local, storage)
}

fn retry_key(n: u8) -> Bytes { Bytes::from(vec![n; 16]) }

fn create(name: &str, key: u8) -> proto::CreateRequest {
    use sha2::{Digest, Sha256};
    let ids = Sha256::new().chain_update([key]).chain_update(name.as_bytes()).finalize();
    proto::CreateRequest {
        name: name.into(), retry_key: retry_key(key), database_id: Bytes::copy_from_slice(&ids[..16]),
        history_id: Bytes::copy_from_slice(&ids[16..]), grants: vec!["alice".into(), "bob".into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn pool_create_drop_and_rebind_reuse_the_route_and_an_operator_can_repoint_it() {
    let store = Arc::new(MemoryStore::default());
    let node_registers = Registers::new(Arc::new(NodeRegisters(store.clone())));
    let control_registers = Registers::new(store);
    let (api, _) = local(&node_registers);
    let (cell, p, q) = (Cell::new("c"), pool("p"), pool("q"));
    let backend = api.bind_for(Caller::Pool(p.clone()), "alice");
    let first = backend.create(create("orders", 1)).await.unwrap();
    let first = db_of(&first.database_id);
    let route = node_registers.routes().route(&cell, "orders").await.unwrap().unwrap();
    assert_eq!(route.value.pool, p);
    assert_eq!(node_registers.routes().put_route(&cell, "orders", Some(&route.tag), &RouteRecord::new(q.clone(), Tier::Free))
        .await.unwrap_err().category, rtdb_value::error::AnomalyCategory::Forbidden);

    backend.drop_database(drop_request(first, 3)).await.unwrap();
    assert_eq!(node_registers.names().name(&p, "orders").await.unwrap().unwrap().value, NameRecord::Dropped { db: first });
    assert_eq!(node_registers.routes().route(&cell, "orders").await.unwrap(), Some(route.clone()));
    assert_eq!(node_registers.routes().claim_route(&cell, "orders", &q, Tier::Standard).await.unwrap_err().code, "rtdb/name-taken");
    assert_eq!(node_registers.routes().claim_route(&cell, "orders", &p, Tier::Free).await.unwrap_err().code, "rtdb/name-taken");
    let replacement = backend.create(create("orders", 2)).await.unwrap();
    assert_eq!(node_registers.names().name(&p, "orders").await.unwrap().unwrap().value.serving(),
        Some(db_of(&replacement.database_id)));
    assert_eq!(node_registers.routes().route(&cell, "orders").await.unwrap(), Some(route));

    let other = Db(uuid::Uuid::new_v4());
    control_registers.names().put_name(&q, "orders", None, &NameRecord::bound(other)).await.unwrap();
    let control = Control { registers: control_registers, cell: cell.clone() };
    control.route_to("orders", &q).await.unwrap();
    assert_eq!(node_registers.routes().route(&cell, "orders").await.unwrap().unwrap().value,
        RouteRecord::new(q, Tier::Standard));
}

struct ObserveCreate {
    registers: Registers,
    local: Arc<Local>,
}

impl Acts for ObserveCreate {
    fn act<'a>(&'a self, pool: &'a Pool, db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        Box::pin(async move {
            if let Act::CreateReserved { name, db, .. } = act {
                let cell = Cell::new("c");
                let record = self.registers.shared().named_records().named(&cell, *db).await?.unwrap().value;
                let access = record.provisioned.unwrap().access;
                assert!(access.admits(Some("alice")));
                assert!(!access.admits(Some("tenant")));
                assert!(self.registers.names().name(pool, name).await?.is_none());
                assert!(self.registers.routes().route(&cell, name).await?.is_none());
                let answered = self.local.act(pool, Some(*db), act).await?;
                assert_eq!(self.registers.routes().route(&cell, name).await?.unwrap().value.pool, *pool);
                return Ok(answered);
            }
            self.local.act(pool, db, act).await
        })
    }

    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>> {
        self.local.writer(pool, writer)
    }
}

#[tokio::test]
async fn create_records_the_census_register_in_the_birth_root_and_binds_it_to_the_retry() {
    use rtdb_fold_persisted::placed_roots::ColdRoot;

    let (api, _, storage) = local_with_storage(&registers());
    let groups = proto::CensusRegister {
        counters: Vec::new(),
        version: 3,
        groups: vec![proto::CensusGroup { name: "rows".into(), prefix: Bytes::from_static(b"\x01") }],
    };
    let request = proto::CreateRequest { census_register: Some(groups.clone()), ..create("orders", 1) };
    let client = api.bind("alice");
    let created = client.create(request.clone()).await.unwrap();
    let ColdRoot::Empty { census, .. } = storage.stored_birth(db_of(&created.database_id)).await.unwrap()
        else { panic!("expected an empty birth root") };
    assert_eq!(census.version(), groups.version);
    assert_eq!(census.groups()[0].prefix.as_slice(), groups.groups[0].prefix.as_ref());
    assert_eq!(client.create(request.clone()).await.unwrap(), created);

    let changed = proto::CreateRequest {
        census_register: Some(proto::CensusRegister { version: 4, ..groups }),
        ..request
    };
    assert!(matches!(client.create(changed).await, Err(Reason::KeyConflict(_))));
}

#[tokio::test]
async fn create_installs_exact_grants_and_tenant_deny_before_the_route_resolves() {
    let registers = registers();
    let (_, local) = local(&registers);
    let cell = Cell::new("c");
    let acts = Arc::new(ObserveCreate { registers: registers.clone(), local });
    let api = LifecycleApi::for_test(registers.clone(), cell.clone(), acts, options(), &rtdb_testkit::TestHostClock);
    let request = create("orders", 1);
    let created = api.bind("alice").create(request.clone()).await.unwrap();
    let edge = rtdb_cell::edge::Edge::new(registers.clone(), cell.clone(), std::time::Duration::ZERO, None,
        &rtdb_testkit::TestHostClock);
    assert_eq!(created.database_id, request.database_id);
    assert_eq!(created.history_id, request.history_id);
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(birth)) }) = &created.birth else {
        panic!("create must return signed CreatedBirthEvidence");
    };
    let (verified, genesis) = crate::protocol::seal_evidence::verify_created_birth(birth).unwrap();
    assert_eq!(verified.database.as_bytes(), request.database_id.as_ref());
    assert_eq!(verified.history.as_bytes(), request.history_id.as_ref());
    assert_eq!(verified.writer_epoch, created.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch);
    assert_eq!((genesis.db.pool.as_str(), genesis.db.cell.as_str()), ("p", "c"));
    let resolved = edge.resolve(&request.name).await.unwrap();
    assert_eq!(resolved.db, db_of(&created.database_id));
    let record = registers.shared().named_records().named(&cell, resolved.db).await.unwrap().unwrap().value.provisioned.unwrap();
    assert_eq!(record.history, db_of(&created.history_id).0);
    assert!(record.access.admits(Some("alice")));
    assert!(!record.access.admits(Some("tenant")));
}

async fn fork_retry_key(node: &Node, key: u8) -> Bytes {
    let (lower, _) = wire::run(&node.lifecycle, Act::ReadForkTime).await.unwrap().fork_time_micros.unwrap();
    let mut bytes = [key; 16];
    bytes[..8].copy_from_slice(&lower.div_euclid(1_000).to_be_bytes());
    Bytes::copy_from_slice(&bytes)
}

async fn exact_fork(node: &Node, name: &str, parent: Db, key: u8) -> proto::ForkRequest {
    node.lifecycle.wake(parent, false).await.unwrap();
    let segment = head(&node.log, parent).await.value.segment().unwrap();
    if node.db(parent).segments.query(&segment).await.unwrap().commit.0 == 0 {
        node.writer_of(parent).append(segment.genesis.base, vec![logkeeper_contract::Record::plain(Bytes::from_static(b"fork point"), [0; 32])]).await.unwrap();
    }
    let checkpoint = parked_checkpoint(node, parent).await;
    let position = checkpoint.through.0;
    let seal = node.lifecycle.cut_seal(name, position).await.unwrap().expect("parked exact seal");
    proto::ForkRequest {
        parent_cut: Some(proto::Cut {
            database_id: super::wire(parent), position, time_micros: cut_time_at(position),
        }),
        parent_seal: Some(crate::protocol::seal_evidence::seal_evidence(
            &seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact,
        )),
        child_database_id: Bytes::from(vec![key + 100; 16]),
        retry_key: fork_retry_key(node, key).await,
        mode: proto::LifecycleMode::Order.into(),
        key_ranges: Vec::new(),
        feed_key: Bytes::new(),
    }
}

fn replay(fork: &proto::ForkRequest) -> proto::ForkRequest {
    proto::ForkRequest { mode: proto::LifecycleMode::ReplayOnly.into(), ..fork.clone() }
}

fn attach(fork: &proto::ForkRequest, name: &str) -> proto::AttachRequest {
    proto::AttachRequest {
        child_database_id: fork.child_database_id.clone(),
        fork_retry_key: fork.retry_key.clone(),
        name: name.into(),
        grants: vec!["alice".into()],
    }
}

fn assert_scope(scope: &Option<proto::ServingScope>, db: Db, writer_epoch: u64) {
    assert_eq!(scope.as_ref(), Some(&proto::ServingScope::placed(
        proto::ScopeRef { database_id: Bytes::copy_from_slice(db.0.as_bytes()), writer_epoch }, "p", "c",
    )));
}

fn db_of(wire: &[u8]) -> Db { Db(uuid::Uuid::from_slice(wire).expect("16 bytes")) }

#[tokio::test]
async fn a_suspend_retry_replays_while_suspended_and_is_gone_after_resume() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    local.node.lifecycle.wake(db, false).await.unwrap();
    let epoch = local.node.lifecycle.version(db).unwrap().0;
    let scope = Some(proto::ScopeRef { database_id: created.database_id, writer_epoch: epoch });
    let read = proto::ReadSuspensionRequest { scope: scope.clone() };
    let SuspensionRead::Running(running) = backend.read_suspension(read.clone()).await.unwrap() else { panic!("expected running") };
    assert_scope(&Some(running), db, epoch);
    let suspend = proto::SuspendRequest { scope: scope.clone(), retry_key: retry_key(2) };
    let receipt = backend.suspend(suspend.clone()).await.unwrap();
    assert_scope(&receipt.scope, db, epoch);
    let fence = head(&local.node.log, db).await;
    assert_eq!(receipt.fence_head_version, fence.version.0);
    assert_eq!(receipt.fence_cut.as_ref().unwrap().position, fence.value.recorded().0);
    assert_eq!(backend.suspend(suspend.clone()).await.unwrap(), receipt);
    assert_eq!(backend.read_suspension(read.clone()).await.unwrap(), SuspensionRead::Suspended(receipt.clone()));

    let stale_cut = Some(proto::Cut { database_id: created.database_id.clone(), position: 99, time_micros: Some(9_900) });
    let moved = backend.resume(proto::ResumeRequest {
        scope: scope.clone(), retry_key: retry_key(5), expected_head: stale_cut,
    }).await.unwrap_err();
    assert_eq!(moved, Reason::HeadMoved(proto::refusal::HeadMoved {
        head: receipt.fence_cut.clone(),
        head_version: fence.version.0,
        held: Some(proto::SuspensionIdentity { retry_key: retry_key(2), scope: receipt.scope.clone() }),
    }));
    assert_eq!(head(&local.node.log, db).await, fence, "a stale resume leaves the parked head and suspension untouched");

    let resume_request = proto::ResumeRequest {
        scope, retry_key: retry_key(3), expected_head: receipt.fence_cut.clone(),
    };
    let resumed = backend.resume(resume_request.clone()).await.unwrap();
    assert_eq!(backend.resume(resume_request).await.unwrap(), resumed, "an exact replay returns the original receipt");
    assert_scope(&resumed.successor, db, head(&local.node.log, db).await.version.0);
    assert!(matches!(backend.read_suspension(read).await, Err(Reason::Gone(_))));
    assert!(matches!(backend.suspend(suspend).await, Err(Reason::Gone(_))));
    assert!(matches!(backend.drop_database(scoped_drop(db, epoch, 4)).await, Err(Reason::Gone(_))));
    assert!(registers.shared().drops().dropped(&pool("p"), db).await.unwrap().is_none());
}

#[tokio::test]
async fn a_suspended_drop_binds_the_original_epoch_through_an_erase_only_wake() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    local.node.lifecycle.wake(db, false).await.unwrap();
    let epoch = local.node.lifecycle.version(db).unwrap().0;
    let drop = scoped_drop(db, epoch, 2);
    backend.suspend(proto::SuspendRequest { scope: drop.scope.clone(), retry_key: retry_key(3) }).await.unwrap();
    let parked = head(&local.node.log, db).await;
    assert_eq!(local.node.lifecycle.wake(db, false).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
    assert_eq!(head(&local.node.log, db).await, parked);

    local.node.lifecycle.wake_for_erasure(db, false).await.unwrap();
    let erase_only = local.node.lifecycle.version(db).unwrap().0;
    assert!(erase_only > epoch);
    assert!(matches!(backend.drop_database(scoped_drop(db, erase_only, 4)).await, Err(Reason::WriterEpochStale(_))));
    assert!(registers.shared().drops().dropped(&pool("p"), db).await.unwrap().is_none());

    assert_eq!(backend.drop_database(drop).await.unwrap().database_id, created.database_id);
    assert!(matches!(head(&local.node.log, db).await.value, Head::End { .. }));
}

#[tokio::test]
async fn a_bound_drop_with_a_different_origin_cannot_report_the_first_receipt() {
    use rtdb_store::directory::registers::dropped::{DropOrigin, DropRecord};

    let registers = registers();
    let (api, _) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let epoch = created.scope.unwrap().r#ref.unwrap().writer_epoch;
    let record = DropRecord {
        unreadable_by_micros: 10,
        origin: DropOrigin {
            caller_label: b"first".to_vec(),
            retry: Some(RetryId::new("alice", &retry_key(2))),
            scope_epoch: Some(epoch),
        },
    };
    registers.shared().drops().record_drop(&pool("p"), db, &record).await.unwrap();
    assert!(matches!(api.bind("bob").drop_database(scoped_drop(db, epoch, 2)).await, Err(Reason::Gone(_))));
    assert_eq!(registers.shared().drops().dropped(&pool("p"), db).await.unwrap(), Some(record));
}

fn gone_with(cause: GoneCause, pool: Option<&str>, database: Option<Db>) -> Reason {
    Reason::Gone(Gone {
        current_scope: None,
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
    assert_scope(&created.scope, orders, head(&local.node.log, orders).await.version.0);
    let fork = exact_fork(&local.node, "orders", orders, 2).await;
    assert_eq!(registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders));
    assert_eq!(registers.shared().named_records().named(&Cell::new("c"), orders).await.unwrap().unwrap().value.name, "orders");
    assert_eq!(registers.routes().route(&Cell::new("c"), "orders").await.unwrap().unwrap().value.tier, Tier::Standard);

    let forked = backend.fork(fork.clone()).await.expect("fork");
    let child = db_of(&forked.database_id);
    assert_scope(&forked.scope, child, head(&local.node.log, child).await.version.0);
    assert_eq!(forked.at, fork.parent_cut);
    let attached = backend.attach(attach(&fork, "orders-copy")).await.expect("attach");
    assert_eq!(attached.birth, Some(proto::BirthEvidence { birth: forked.birth.clone().map(proto::birth_evidence::Birth::Forked) }));
    assert_eq!(registers.names().name(&pool("p"), "orders-copy").await.unwrap().unwrap().value.serving(), Some(child));

    let before = head(&local.node.log, orders).await;
    let request = proto::RestoreRequest {
        keep_undone: Some(proto::KeepUndone { keep_as: "orders-undone".into() }),
        ..scoped_restore(orders, before.version.0, 0, 3)
    };
    let restored = backend.restore(request.clone()).await.expect("restore");
    let after = head(&local.node.log, orders).await;
    assert_scope(&restored.predecessor, orders, before.version.0);
    assert_scope(&restored.successor, orders, after.version.0 - 1);
    assert_eq!(after.version.0, before.version.0 + 2);
    let mark = restored.restored.as_ref().unwrap();
    let evidence = restored.cut_evidence.as_ref().unwrap();
    assert_eq!(evidence.surviving_cut, request.to);
    assert_eq!(mark.cap, Some(0));
    assert_eq!(evidence.source_through, before.value.recorded().0);
    assert!(matches!(&evidence.proof, Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
        anchor: Some(proto::read_cut_evidence::Anchor::Genesis(_)), sealed: None,
    }))));
    let kept = db_of(restored.kept_database_id.as_deref().expect("kept"));
    assert_eq!(registers.names().name(&pool("p"), "orders-undone").await.unwrap().unwrap().value.serving(), Some(kept));
    assert_eq!(registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders), "restored in place");

    let dropped = backend.drop_database(scoped_drop(orders, after.version.0, 4)).await.expect("drop");
    assert_eq!(dropped.database_id, created.database_id);
    let again = backend.drop_database(scoped_drop(orders, after.version.0, 5)).await;
    assert_eq!(again, Err(crate::protocol::gone(GoneCause::Dropped)), "a new key finds it dropped");
}

#[tokio::test]
async fn a_restore_recovered_after_a_lost_reply_keeps_both_scopes() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("restore", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    local.node.lifecycle.wake(db, false).await.unwrap();
    let before = head(&local.node.log, db).await;
    let segment = before.value.segment().unwrap();
    let next = logkeeper_contract::Lsn(local.node.db(db).segments.query(&segment).await.unwrap().commit.0 + 1);
    local.node.writer_of(db).append(next, vec![logkeeper_contract::Record::plain(Bytes::from_static(b"undone"), [0; 32])]).await.unwrap();
    let rewind = scoped_restore(db, before.version.0, 0, 2);
    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(backend.restore(rewind.clone()).await, Err(Reason::Unavailable(Empty {})));
    let after = head(&local.node.log, db).await;
    assert!(matches!(after.value, Head::Cold(..)));
    assert!(after.version > before.version);

    let replayed = backend.restore(rewind.clone()).await.unwrap();
    assert_scope(&replayed.predecessor, db, before.version.0);
    assert_scope(&replayed.successor, db, after.version.0 - 1);
    assert!(replayed.cut_evidence.is_some());
    assert_eq!(backend.restore(rewind.clone()).await.unwrap(), replayed);
    assert_eq!(head(&local.node.log, db).await.version, after.version);

    let marker = replayed.marker_evidence.as_ref().unwrap();
    let at = marker.cut.as_ref().unwrap().position;
    assert_eq!(at, after.value.recorded().0);
    let sealed = marker.exact.as_ref().unwrap().sealed.as_ref().unwrap();
    let (genesis, batch) = crate::protocol::seal_evidence::decode(sealed, None).unwrap();
    assert_eq!(genesis.base.0, at);
    assert_eq!(rtdb_log::writer_seal::VerifiedSeal::verify(&genesis, &batch.unwrap()).unwrap().seal().last.0, at);

    let unwritten = scoped_restore(db, after.version.0, at + 1, 3);
    assert_eq!(backend.restore(unwritten.clone()).await, Err(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: unwritten.to })));
    assert!(matches!(backend.restore(scoped_restore(db, before.version.0, 0, 4)).await, Err(Reason::WriterEpochStale(_))));
    let unchanged = backend.restore(scoped_restore(db, after.version.0, 0, 5)).await.unwrap();
    assert_eq!(unchanged.predecessor, unchanged.successor);
    assert_scope(&unchanged.successor, db, after.version.0);
    assert!(unchanged.restored.is_none() && unchanged.cut_evidence.is_none());
    assert_eq!(head(&local.node.log, db).await.version, after.version);
}

#[tokio::test]
async fn a_retried_key_answers_the_same_outcome_and_makes_nothing_more() {
    let registers = registers();
    let (api, _) = local(&registers);
    let first = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let second = api.bind("alice").create(create("orders", 1)).await.expect("retry");
    assert_eq!(first, second, "the recorded outcome");
    assert_eq!(api.bind("bob").create(create("orders", 1)).await, Err(Reason::Forbidden(Empty {})));
    assert_eq!(api.bind("alice").create(create("orders", 1)).await, Ok(first), "bob's refusal did not touch alice's record");
}

const PG_SOURCE: &str = "xtdb.postgres.proto.PostgresSourceConfig";

fn spec(kind: &str) -> proto::SourceSpec {
    proto::SourceSpec { kind: kind.into(), settings: Bytes::from_static(b"settings"), credential: "orders-pg".into() }
}

fn declared(kind: &str) -> SourceDeclaration {
    SourceDeclaration { kind: kind.into(), settings: b"settings".to_vec(), credential: CredentialRef::new("orders-pg").unwrap() }
}

#[tokio::test]
async fn a_create_that_names_a_source_is_born_bound_to_it_before_its_name_binds() {
    let registers = registers();
    let (api, _, storage) = local_with_storage(&registers);
    let request = proto::CreateRequest { source: Some(spec(PG_SOURCE)), ..create("orders", 1) };
    let orders = db_of(&api.bind("alice").create(request.clone()).await.expect("create").database_id);
    assert_eq!(storage.source_fold.lock().bound.get(&orders), Some(&BoundSource { source: declared(PG_SOURCE), cursor: None }));
    assert_eq!(registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders));
    let again = api.bind("alice").create(request).await.expect("a retry answers the recorded create");
    assert_eq!(db_of(&again.database_id), orders);
}

#[tokio::test]
async fn a_create_whose_source_its_writer_refuses_creates_nothing() {
    let registers = registers();
    let (api, _, storage) = local_with_storage(&registers);
    let request = proto::CreateRequest { source: Some(spec(UNREGISTERED_SOURCE_KIND)), ..create("orders", 1) };
    assert_eq!(api.bind("alice").create(request).await, Err(Reason::Unsupported(Unsupported { feature: "rtdb/source-kind".into() })));
    assert!(registers.names().name(&pool("p"), "orders").await.unwrap().is_none(), "no name binds the refused create's database");
    assert!(storage.source_fold.lock().bound.is_empty());
    api.bind("alice").create(create("orders", 2)).await.expect("the name is still free");
}

#[tokio::test]
async fn deadline_edits_replay_the_same_generation_and_leave_the_database_parked() {
    use proto::edit_deadline_request::Edit;
    use rtdb_cell::registers::due::DueKind;
    let registers = registers();
    let (api, local, _) = local_with_storage(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let deadline = |retry, edit| proto::EditDeadlineRequest {
        database_id: created.database_id.clone(), role: "refresh".into(), retry_key: retry_key(retry), edit: Some(edit),
    };
    let p = pool("p");
    let parked = rtdb_testkit::cell::head(&local.node.log, db).await;
    let set = deadline(2, Edit::SetAtMicros(50_000_000));
    let first = backend.edit_deadline(set.clone()).await.unwrap();
    assert_eq!(first.role, "refresh");
    let move_request = deadline(3, Edit::MoveAtMicros(70_000_000));
    let moved = backend.edit_deadline(move_request.clone()).await.unwrap();
    assert_ne!(first.event_id, moved.event_id);
    assert_eq!(backend.edit_deadline(set).await.unwrap(), first);
    let cancel_request = deadline(4, Edit::Cancel(proto::Empty {}));
    let cancelled = backend.edit_deadline(cancel_request.clone()).await.unwrap();
    assert!(cancelled.event_id.is_empty());
    assert!(registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value.armed.is_empty());
    assert!(registers.timers().markers_of(&p, &db.to_string()).await.unwrap().iter().all(|marker| marker.kind != DueKind::Deadline));
    let reused = backend.edit_deadline(deadline(5, Edit::SetAtMicros(90_000_000))).await.unwrap();
    assert_eq!(backend.edit_deadline(move_request).await.unwrap(), moved);
    assert_eq!(backend.edit_deadline(cancel_request).await.unwrap(), cancelled);
    let state = registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value;
    assert_eq!(state.armed["refresh"].at_micros, 90_000_000);
    assert_eq!(&state.armed["refresh"].token.as_bytes()[..], reused.event_id.as_ref());
    assert_eq!(rtdb_testkit::cell::head(&local.node.log, db).await, parked);
}

#[tokio::test]
async fn deadline_receipt_expiry_keeps_the_armed_deadline() {
    use proto::edit_deadline_request::Edit;
    use rtdb_cell::registers::due::DueKind;

    let registers = registers();
    let (api, local, _) = local_with_storage(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let set = backend.edit_deadline(proto::EditDeadlineRequest {
        database_id: created.database_id, role: "refresh".into(), retry_key: retry_key(2),
        edit: Some(Edit::SetAtMicros(i64::MAX)),
    }).await.unwrap();
    let token = uuid::Uuid::from_slice(&set.event_id).unwrap();
    let lifecycle = &local.node.lifecycle;
    let deadlines = registers.shared().deadlines();
    let receipt = deadlines.receipt(lifecycle.cell(), db, token).await.unwrap().unwrap();
    let markers = registers.timers().markers_of(lifecycle.pool(), &db.to_string()).await.unwrap().into_iter()
        .filter(|marker| marker.kind == DueKind::DeadlineReceiptExpiry).collect::<Vec<_>>();
    assert_eq!(markers.len(), 1);
    assert_eq!((markers[0].kind, markers[0].at), (DueKind::DeadlineReceiptExpiry, receipt.expires_at));
    let before = registers.timers().due(lifecycle.pool(), &markers[0].prefix(), receipt.expires_at - 1, 64).await.unwrap();
    assert!(before.iter().all(|work| work.marker != markers[0]));
    let runner = lifecycle.due_timers(100);
    runner.fire(&markers[0], receipt.expires_at).await.unwrap();
    assert!(deadlines.receipt(lifecycle.cell(), db, token).await.unwrap().is_none());
    assert_eq!(deadlines.state(lifecycle.pool(), db).await.unwrap().unwrap().value.armed["refresh"].token, token);
}

#[tokio::test]
async fn deadline_capacity_race_refuses_one_edit_and_replays_its_refusal() {
    use proto::edit_deadline_request::Edit;
    let registers = registers();
    let (api, _, _) = local_with_storage(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let request = |retry, role, edit| proto::EditDeadlineRequest {
        database_id: created.database_id.clone(), role, retry_key: retry_key(retry), edit: Some(edit),
    };
    for n in 2..=32 {
        backend.edit_deadline(request(n, format!("role-{n}"), Edit::SetAtMicros(50_000_000))).await.unwrap();
    }

    let first = request(33, "first".into(), Edit::SetAtMicros(50_000_000));
    let second = request(34, "second".into(), Edit::SetAtMicros(50_000_000));
    let (a, b) = tokio::join!(backend.edit_deadline(first.clone()), backend.edit_deadline(second.clone()));
    let refusal = Reason::LimitExceeded(LimitExceeded {
        kind: LimitKind::Deadlines.into(),
        limit: Some(32),
    });
    let rejected = match (a, b) {
        (Ok(_), Err(reason)) if reason == refusal => second,
        (Err(reason), Ok(_)) if reason == refusal => first,
        outcomes => panic!("expected exactly one deadline at capacity: {outcomes:?}"),
    };
    let p = pool("p");
    assert_eq!(registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value.armed.len(), 32);
    backend.edit_deadline(request(35, "role-2".into(), Edit::Cancel(Empty {}))).await.unwrap();
    assert_eq!(backend.edit_deadline(rejected.clone()).await, Err(refusal));
    backend.edit_deadline(proto::EditDeadlineRequest { retry_key: retry_key(36), ..rejected }).await.unwrap();
    assert_eq!(registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value.armed.len(), 32);
}

#[tokio::test]
async fn a_fired_deadline_publishes_due_without_waking_and_its_role_can_be_reused() {
    use logkeeper::{Condition, MemoryRegisters, RegisterError, RegisterStore, Tag as KeeperTag};
    use logkeeper_contract::{BoxFuture, DbRef};
    use proto::edit_deadline_request::Edit;
    use rtdb_log::head_feed::{ChangeKind, DeadlineDue, FeedRegisters, HeadFeed};
    use rtdb_log::feed_key::FeedInterval;
    use rtdb_cell::registers::due::DueKind;

    struct Feed(MemoryRegisters);

    impl RegisterStore for Feed {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, KeeperTag)>, RegisterError>> {
            self.0.get(key)
        }

        fn put<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, Result<KeeperTag, RegisterError>> {
            self.0.put(key, value, condition)
        }
    }

    impl FeedRegisters for Feed {
        fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }

        fn list_heads<'a>(&'a self, _: &'a str, _: &'a str, _: usize) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            panic!("firing a deadline does not list current heads")
        }

        fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a KeeperTag) -> BoxFuture<'a, Result<rtdb_log::head_feed::TaggedSummary, RegisterError>> {
            use rtdb_log::head_feed::TaggedSummary;
            Box::pin(async move {
                Ok(match self.0.get(key).await? {
                    Some((_, actual)) if &actual == tag => TaggedSummary::Unchanged,
                    Some((bytes, actual)) => TaggedSummary::Changed(bytes, actual),
                    None => TaggedSummary::Missing,
                })
            })
        }

        fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, Result<Vec<u8>, RegisterError>> {
            Box::pin(async move { Ok(db.db.0.to_be_bytes().to_vec()) })
        }

        fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), RegisterError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let registers = registers();
    let feed = Arc::new(HeadFeed::new(Arc::new(Feed(MemoryRegisters::new()))));
    let (api, local, _) = local_with_feed(&registers, Some(feed.clone()));
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let p = pool("p");
    let request = proto::EditDeadlineRequest {
        database_id: created.database_id, role: "refresh".into(), retry_key: retry_key(2),
        edit: Some(Edit::SetAtMicros(50_000_123)),
    };
    let first = backend.edit_deadline(request.clone()).await.unwrap();
    let due = registers.timers().markers_of(&p, &db.to_string()).await.unwrap().into_iter()
        .find(|marker| marker.kind == DueKind::Deadline).unwrap();
    let parked = head(&local.node.log, db).await;
    local.node.lifecycle.due_timers(100).fire(&due, due.at).await.unwrap();
    assert_eq!(head(&local.node.log, db).await, parked);
    assert!(registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value.armed.is_empty());
    let entries = feed.pages(&local.node.log.scope, &[FeedInterval { start: Vec::new(), end: None }], &Default::default(), 16).await.unwrap();
    let due = entries.iter().flat_map(|page| &page.entries).find(|entry| entry.kind == ChangeKind::Due).unwrap();
    let event = DeadlineDue::decode(&due.detail).unwrap();
    assert_eq!((event.role.as_str(), event.at_micros), ("refresh", 50_000_123));
    assert_eq!(&event.token.as_bytes()[..], first.event_id.as_ref());
    let reused = backend.edit_deadline(proto::EditDeadlineRequest { retry_key: retry_key(3), ..request.clone() }).await.unwrap();
    assert_ne!(reused.event_id, first.event_id);
    assert_eq!(backend.edit_deadline(request).await.unwrap(), first);
    let state = registers.shared().deadlines().state(&p, db).await.unwrap().unwrap().value;
    assert_eq!(&state.armed["refresh"].token.as_bytes()[..], reused.event_id.as_ref());
}

#[tokio::test]
async fn bind_source_and_unbind_source_reach_the_databases_writer() {
    let registers = registers();
    let (api, _, storage) = local_with_storage(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.expect("create");
    let orders = db_of(&created.database_id);
    let cursor = proto::SourceCursor { position: Some(proto::source_cursor::Position::PgStream(proto::source_cursor::PgStream { lsn: 7 })) };
    let bind = proto::BindSourceRequest {
        database_id: created.database_id.clone(), retry_key: retry_key(2), source: Some(spec(PG_SOURCE)), cursor: Some(cursor),
    };
    let bound = backend.bind_source(bind.clone()).await.expect("bind");
    assert_eq!(bound.database_id, created.database_id);
    let at = rtdb_format::source::SourceCursor::Pg(rtdb_format::source::PgPosition::Stream { lsn: 7 });
    assert_eq!(storage.source_fold.lock().bound.get(&orders), Some(&BoundSource { source: declared(PG_SOURCE), cursor: Some(at) }));
    assert_eq!(backend.bind_source(bind).await, Ok(bound), "a retried bind answers its recorded outcome");

    let unbind = proto::UnbindSourceRequest { database_id: created.database_id.clone(), retry_key: retry_key(3) };
    let unbound = backend.unbind_source(unbind.clone()).await.expect("unbind");
    assert_eq!(unbound.database_id, created.database_id);
    assert!(storage.source_fold.lock().bound.get(&orders).is_none());
    assert_eq!(backend.unbind_source(unbind).await, Ok(unbound), "a retried unbind answers its recorded outcome");
}

#[tokio::test]
async fn a_node_of_another_pool_may_not_bind_a_databases_source() {
    let registers = registers();
    let (api, _, storage) = local_with_storage(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let bind = proto::BindSourceRequest { database_id: created.database_id, retry_key: retry_key(2), source: Some(spec(PG_SOURCE)), cursor: None };
    let refused = api.bind_for(Caller::Pool(pool("q")), "alice").bind_source(bind).await;
    assert_eq!(refused, Err(Reason::Forbidden(Empty {})));
    assert!(storage.source_fold.lock().bound.is_empty());
}

/// The control process's acts over two nodes of pool `p` sharing one log world, `x` (key 1) and `y` (key 2): each act
/// enters at the node `entry` names, and a `Redirect` is followed to the node whose writer key it names, as the edge
/// follows one. While `lose_answers` is above zero, an act runs and its answer is lost, as a control process that crashed
/// before recording it sees.
struct Routed {
    nodes: [Node; 2],
    entry: AtomicUsize,
    lose_answers: AtomicUsize,
}

const X: usize = 0;
const Y: usize = 1;

impl Routed {
    fn enter(&self, node: usize) { self.entry.store(node, Ordering::SeqCst) }

    fn lose_next_answer(&self) { self.lose_answers.store(1, Ordering::SeqCst) }

    fn node(&self, node: usize) -> &Node { &self.nodes[node] }
}

impl Acts for Routed {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        Box::pin(async move {
            let mut at = self.entry.load(Ordering::SeqCst);
            let mut acted = wire::run(&self.nodes[at].lifecycle, act.clone()).await?;
            while let Answered::Redirect { writer } = &acted.outcome {
                let next = [X, Y].into_iter().find(|node| writer_digest(key(*node as u8 + 1)) == *writer).expect("the redirect names a node of the pool");
                assert_ne!(next, at, "a node never redirects to itself");
                at = next;
                acted = wire::run(&self.nodes[at].lifecycle, act.clone()).await?;
            }
            if !matches!(act, Act::CheckUnclaimed { .. } | Act::ReadForkTime) && take_lost_answer(&self.lose_answers) {
                return Err(rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/peer-io", "lost the answer"));
            }
            Ok(acted)
        })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: KeyDigest) -> Fut<'a, Option<NodeRef>> { Box::pin(async { Ok(None) }) }
}

fn two_nodes(registers: &Registers) -> (Arc<LifecycleApi>, Arc<Routed>, Arc<FakeStorage>) {
    let storage = Arc::new(FakeStorage::default());
    let shared = SharedLog::default();
    let x = node(registers, &storage, vec![(pool("p"), shared.as_writer(key(1)))], "x", key(1));
    let y = node(registers, &storage, vec![(pool("p"), shared.as_writer(key(2)))], "y", key(2));
    let routed = Arc::new(Routed { nodes: [x, y], entry: AtomicUsize::new(X), lose_answers: AtomicUsize::new(0) });
    (LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::clone(&routed) as Arc<dyn Acts>, options(), &rtdb_testkit::TestHostClock), routed, storage)
}

/// `orders`, created through `x` and awake there, so `x` writes it.
async fn written_by_x(api: &Arc<LifecycleApi>, routed: &Routed) -> (Bytes, Db) {
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let orders = db_of(&created.database_id);
    assert_eq!(routed.node(X).lifecycle.wake(orders, false).await.expect("wake on x"), rtdb_cell::decide::Outcome::Writing { db: orders });
    (created.database_id, orders)
}

#[tokio::test]
async fn a_bind_source_at_a_non_writer_redirects_and_binds_once_on_the_writer_under_its_retry_key() {
    let registers = registers();
    let (api, routed, storage) = two_nodes(&registers);
    let backend = api.bind("alice");
    let (database_id, orders) = written_by_x(&api, &routed).await;
    let bind = proto::BindSourceRequest { database_id: database_id.clone(), retry_key: retry_key(2), source: Some(spec(PG_SOURCE)), cursor: None };

    routed.enter(Y);
    routed.lose_next_answer();
    assert!(matches!(backend.bind_source(bind.clone()).await, Err(Reason::Unavailable(_))), "the writer bound, and the answer was lost");
    routed.enter(X);
    routed.lose_next_answer();
    assert!(matches!(backend.bind_source(bind.clone()).await, Err(Reason::Unavailable(_))), "the writer answered its receipt, and the answer was lost");
    routed.enter(Y);
    let bound = backend.bind_source(bind.clone()).await.expect("a retry at the non-writer answers from the writer's receipt");
    assert_eq!(bound, proto::SourceBound { database_id, bound_at: 1 });
    routed.enter(X);
    assert_eq!(backend.bind_source(bind).await, Ok(bound), "a retry at the writer answers the same");

    assert_eq!(storage.source_fold.lock().applied, vec![AppliedSourceCommand { db: orders, bind: true, writer: key(1) }]);
    assert!(routed.node(Y).lifecycle.writing().is_empty(), "the receiving node never wrote orders");
    assert_eq!(routed.node(X).lifecycle.writing(), vec![orders]);
}

#[tokio::test]
async fn an_unbind_source_at_a_non_writer_redirects_and_unbinds_once_on_the_writer_under_its_retry_key() {
    let registers = registers();
    let (api, routed, storage) = two_nodes(&registers);
    let backend = api.bind("alice");
    let (database_id, orders) = written_by_x(&api, &routed).await;
    let bind = proto::BindSourceRequest { database_id: database_id.clone(), retry_key: retry_key(2), source: Some(spec(PG_SOURCE)), cursor: None };
    backend.bind_source(bind).await.expect("bind at the writer");
    let unbind = proto::UnbindSourceRequest { database_id: database_id.clone(), retry_key: retry_key(3) };

    routed.enter(Y);
    routed.lose_next_answer();
    assert!(matches!(backend.unbind_source(unbind.clone()).await, Err(Reason::Unavailable(_))), "the writer unbound, and the answer was lost");
    routed.enter(X);
    routed.lose_next_answer();
    assert!(matches!(backend.unbind_source(unbind.clone()).await, Err(Reason::Unavailable(_))), "the writer answered its receipt, and the answer was lost");
    routed.enter(Y);
    let unbound = backend.unbind_source(unbind.clone()).await.expect("a retry at the non-writer answers from the writer's receipt");
    assert_eq!(unbound, proto::SourceUnbound { database_id });
    routed.enter(X);
    assert_eq!(backend.unbind_source(unbind).await, Ok(unbound), "a retry at the writer answers the same");

    assert_eq!(storage.source_fold.lock().applied, vec![
        AppliedSourceCommand { db: orders, bind: true, writer: key(1) },
        AppliedSourceCommand { db: orders, bind: false, writer: key(1) },
    ]);
    assert!(routed.node(Y).lifecycle.writing().is_empty(), "the receiving node never wrote orders");
}

#[tokio::test]
async fn a_create_with_a_source_binds_once_on_the_node_that_creates_it_and_a_retry_at_either_node_binds_nothing_more() {
    let registers = registers();
    let (api, routed, storage) = two_nodes(&registers);
    let backend = api.bind("alice");
    let request = proto::CreateRequest { source: Some(spec(PG_SOURCE)), ..create("orders", 1) };

    routed.enter(Y);
    routed.lose_next_answer();
    assert!(matches!(backend.create(request.clone()).await, Err(Reason::Unavailable(_))), "y created and bound, and the answer was lost");
    routed.enter(X);
    let created = backend.create(request.clone()).await.expect("a retry at the other node finishes the same create");
    let orders = db_of(&created.database_id);
    routed.enter(Y);
    assert_eq!(backend.create(request).await, Ok(created), "a retry at the creating node answers the same");

    assert_eq!(storage.source_fold.lock().applied, vec![AppliedSourceCommand { db: orders, bind: true, writer: key(2) }]);
    assert_eq!(storage.source_fold.lock().bound.get(&orders), Some(&BoundSource { source: declared(PG_SOURCE), cursor: None }));
    assert!(routed.node(X).lifecycle.writing().is_empty() && routed.node(Y).lifecycle.writing().is_empty(), "the create left orders parked");
}

#[tokio::test]
async fn a_decided_create_with_a_source_answers_its_receipt_while_its_head_is_awake_on_the_other_node() {
    let registers = registers();
    let (api, routed, storage) = two_nodes(&registers);
    let backend = api.bind("alice");
    let request = proto::CreateRequest { source: Some(spec(PG_SOURCE)), ..create("orders", 1) };

    routed.enter(Y);
    routed.lose_next_answer();
    assert!(matches!(backend.create(request.clone()).await, Err(Reason::Unavailable(_))), "y created, bound and named it, and the answer was lost");
    let orders = registers.names().name(&pool("p"), "orders").await.unwrap().and_then(|observed| observed.value.serving()).expect("the name binds it");
    assert_eq!(routed.node(Y).lifecycle.wake(orders, false).await.expect("wake on y"), rtdb_cell::decide::Outcome::Writing { db: orders });

    routed.enter(X);
    let created = backend.create(request).await.expect("a retry at x answers the decided create, wherever its head is");
    assert_eq!(db_of(&created.database_id), orders);
    assert_eq!(storage.source_fold.lock().applied, vec![AppliedSourceCommand { db: orders, bind: true, writer: key(2) }]);
    assert!(routed.node(X).lifecycle.writing().is_empty(), "the retry neither woke nor bound on x");
    assert_eq!(routed.node(Y).lifecycle.writing(), vec![orders]);
}

#[tokio::test]
async fn an_undecided_create_with_a_source_awake_on_the_other_node_answers_unavailable_and_binds_nothing_more() {
    let registers = registers();
    let (api, routed, storage) = two_nodes(&registers);
    let backend = api.bind("alice");
    let request = proto::CreateRequest { source: Some(spec(PG_SOURCE)), ..create("orders", 1) };

    routed.enter(Y);
    storage.refuse_park.store(true, Ordering::SeqCst);
    assert!(matches!(backend.create(request.clone()).await, Err(Reason::Unavailable(_))), "y bound the source and stopped before it parked");
    storage.refuse_park.store(false, Ordering::SeqCst);
    assert!(registers.names().name(&pool("p"), "orders").await.unwrap().is_none(), "the create is undecided: no name binds it");
    let [bound] = storage.source_fold.lock().applied.clone().try_into().expect("one bind applied");
    assert_eq!((bound.bind, bound.writer), (true, key(2)));

    routed.enter(X);
    assert!(matches!(backend.create(request).await, Err(Reason::Unavailable(_))), "x does not take over a head y still holds awake");
    assert!(registers.names().name(&pool("p"), "orders").await.unwrap().is_none());
    assert_eq!(storage.source_fold.lock().applied, vec![bound], "the retry bound nothing more");
    assert!(routed.node(X).lifecycle.writing().is_empty());
}

#[tokio::test]
async fn a_node_of_pool_q_is_refused_an_operation_on_a_pool_p_database() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let orders = db_of(&created.database_id);
    let other = api.bind_for(Caller::Pool(pool("q")), "alice");
    let drop = scoped_drop(orders, created.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, 2);
    assert_eq!(other.drop_database(drop.clone()).await, Err(Reason::Forbidden(Empty {})));
    let fork = exact_fork(&local.node, "orders", orders, 3).await;
    assert_eq!(other.fork(fork).await, Err(Reason::Forbidden(Empty {})));
    let restore = scoped_restore(orders, created.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, 0, 4);
    assert_eq!(other.restore(restore).await, Err(Reason::Forbidden(Empty {})));
    assert_eq!(registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(orders), "nothing acted");
    assert!(registers.routes().route(&Cell::new("c"), "copy").await.unwrap().is_none(), "nothing routed");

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
    assert!(registers.names().name(&pool("p"), "invoices").await.unwrap().is_none(), "nothing acted");
}

#[tokio::test]
async fn an_unfinished_request_is_re_driven_with_its_planned_database() {
    let registers = registers();
    let (api, local) = local(&registers);
    local.fail_after_acting.store(1, Ordering::SeqCst);
    // The act ran and bound the name, but its answer was lost: undecided, so not recorded.
    assert_eq!(api.bind("alice").create(create("orders", 1)).await, Err(Reason::Unavailable(Empty {})));
    let bound = registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving().expect("bound");
    let retried = api.bind("alice").create(create("orders", 1)).await.expect("re-driven");
    assert_eq!(db_of(&retried.database_id), bound, "the retry finished its own attempt, not another database");
}

#[tokio::test]
async fn a_bound_drop_recovers_the_first_receipt_after_a_lost_reply_and_disposal() {
    let registers = registers();
    let (api, local, storage) = local_with_storage(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let db = db_of(&created.database_id);
    let caller_label = Bytes::from_static(&[0, 0xff, b't']);
    let request = proto::DropRequest { caller_label: caller_label.clone(), ..scoped_drop(db, created.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, 2) };

    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(backend.drop_database(request.clone()).await, Err(Reason::Unavailable(Empty {})));
    let retry = RetryId::new("alice", &request.retry_key);
    assert!(registers.retries().retry(api.cell.retry_pool(), &retry).await.unwrap().unwrap().value.outcome.is_none());
    let pool = pool("p");
    let runner = local.node.lifecycle.due_timers(100);
    cell::fire_disposals(&registers, &runner, &pool, db).await;
    assert_eq!(*storage.disposed.lock(), vec![db]);
    let record = registers.shared().drops().dropped(&pool, db).await.unwrap().unwrap();
    assert_eq!(record.origin.caller_label.as_slice(), caller_label.as_ref());
    assert_eq!(record.origin.retry, Some(retry));
    assert_eq!(record.origin.scope_epoch, request.scope.as_ref().map(|scope| scope.writer_epoch));
    let replacement = backend.create(create("orders", 3)).await.unwrap();
    let different_key = proto::DropRequest { retry_key: retry_key(4), ..request.clone() };
    for (principal, attempt) in [("bob", request.clone()), ("alice", different_key)] {
        let id = RetryId::new(principal, &attempt.retry_key);
        let value = RetryRecord {
            request: Request::Drop(attempt.clone()).digest(), planned: None, outcome: None,
            expires_at: SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR), fork: None,
        };
        registers.retries().put_retry(api.cell.retry_pool(), &id, None, &value).await.unwrap();
        assert!(matches!(api.bind(principal).drop_database(attempt).await, Err(Reason::Gone(_))));
    }
    let replayed = backend.drop_database(request.clone()).await.unwrap();
    assert_eq!(replayed.database_id, created.database_id);
    assert_eq!(replayed.unreadable_by_micros, record.unreadable_by_micros);
    assert_eq!(replayed.caller_label, Some(caller_label));
    assert_ne!(replacement.database_id, replayed.database_id);

    registers.shared().drops().forget_drop(&pool, db).await.unwrap();
    assert_eq!(backend.drop_database(request.clone()).await, Ok(replayed));
    assert_eq!(backend.drop_database(proto::DropRequest { caller_label: Bytes::new(), ..request }).await,
        Err(Reason::KeyConflict(Empty {})));
}

#[tokio::test]
async fn a_drop_rejects_an_oversized_caller_label_before_ending_the_database() {
    let registers = registers();
    let (api, _) = local(&registers);
    let backend = api.bind("alice");
    let db = db_of(&backend.create(create("orders", 1)).await.unwrap().database_id);
    let request = proto::DropRequest { caller_label: vec![0; 257].into(), ..drop_request(db, 2) };
    assert_eq!(
        backend.drop_database(request).await,
        Err(Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::CallerLabelBytes.into(),
            limit: Some(256),
        }))
    );
    assert!(registers.shared().drops().dropped(&pool("p"), db).await.unwrap().is_none());
    assert_eq!(registers.names().name(&pool("p"), "orders").await.unwrap().unwrap().value.serving(), Some(db));
}

#[test]
fn a_drop_retry_reply_without_the_caller_label_is_refused() {
    let reply = proto::DropReply {
        database_id: Bytes::new(),
        outcome: Some(proto::drop_reply::Outcome::Dropped(proto::Dropped {
            database_id: Bytes::new(), unreadable_by_micros: 10, caller_label: None,
        })),
    };
    assert!(super::decode_reply(super::Verb::Drop, &reply.encode_to_vec()).is_none());
}

#[tokio::test]
async fn fork_replay_returns_the_identical_child_cut_and_exact_seal_after_a_lost_reply() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = backend.create(create("orders", 1)).await.unwrap();
    let fork = exact_fork(&local.node, "orders", db_of(&parent.database_id), 2).await;
    assert_eq!(backend.fork(replay(&fork)).await, Err(Reason::NoDecision(Empty {})));
    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(backend.fork(fork.clone()).await, Err(Reason::Unavailable(Empty {})));

    let receipt = backend.fork(replay(&fork)).await.unwrap();
    assert_eq!(receipt.database_id, fork.child_database_id);
    assert_eq!(receipt.at, fork.parent_cut);
    assert_eq!(receipt.sealed, fork.parent_seal);
    let sealed = receipt.sealed.as_ref().unwrap();
    assert_eq!(sealed.kind, proto::SealKind::Exact as i32);
    assert!(!sealed.genesis.is_empty());
    assert_eq!(backend.fork(fork.clone()).await, Ok(receipt.clone()));
    assert_eq!(backend.fork(replay(&fork)).await, Ok(receipt));
    assert_eq!(api.bind("bob").fork(replay(&fork)).await, Err(Reason::NoDecision(Empty {})));
    let conflict = proto::ForkRequest { child_database_id: Bytes::from_static(&[8; 16]), ..replay(&fork) };
    assert_eq!(backend.fork(conflict).await, Err(Reason::KeyConflict(Empty {})));
    let bad_mode = proto::ForkRequest { mode: 9, ..fork };
    assert!(matches!(backend.fork(bad_mode).await, Err(Reason::Unsupported(_))));
}

#[tokio::test]
async fn discard_settles_one_born_and_one_unborn_reservation_and_excludes_attach() {
    use proto::fork_discarded::Fence;

    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = backend.create(create("orders", 1)).await.unwrap();
    let born = exact_fork(&local.node, "orders", db_of(&parent.database_id), 2).await;
    let unborn = proto::ForkRequest { child_database_id: Bytes::from_static(&[103; 16]),
        retry_key: fork_retry_key(&local.node, 3).await, ..born.clone() };
    backend.fork(born.clone()).await.unwrap();
    assert_eq!(api.bind("bob").discard_fork(born.clone()).await, Err(Reason::Forbidden(Empty {})));
    let first = backend.discard_fork(born.clone()).await.unwrap();
    let second = backend.discard_fork(unborn.clone()).await.unwrap();
    assert!(matches!(first.fence, Some(Fence::Ended(_))));
    assert!(matches!(second.fence, Some(Fence::RetiredUnborn(_))));
    assert_eq!(backend.discard_fork(born.clone()).await, Ok(first));
    assert_eq!(backend.discard_fork(unborn.clone()).await, Ok(second));
    assert_eq!(backend.attach(proto::AttachRequest {
        child_database_id: born.child_database_id, fork_retry_key: born.retry_key,
        name: "attached".to_owned(), grants: vec!["alice".to_owned()],
    }).await, Err(Reason::ForkDiscardSelected(Empty {})));
    assert!(matches!(local.node.db(db_of(&unborn.child_database_id)).head().await,
        Err(logkeeper_contract::Refusal::RetiredUnborn { .. })));
}

#[tokio::test]
async fn replay_recovers_a_sealed_fork_and_leaves_its_reserved_sibling_unborn() {
    use rtdb_cell::registers::retry::ForkRetry;
    use rtdb_store::directory::registers::named::{Provisioned, TenantAccess};

    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = backend.create(create("orders", 1)).await.unwrap();
    let first = exact_fork(&local.node, "orders", db_of(&parent.database_id), 2).await;
    let sibling = proto::ForkRequest {
        retry_key: fork_retry_key(&local.node, 3).await,
        child_database_id: Bytes::from_static(&[103; 16]),
        feed_key: Bytes::from_static(b"custody/sibling"),
        ..first.clone()
    };
    let child = db_of(&sibling.child_database_id);
    let id = RetryId::new("alice", &sibling.retry_key);
    let request = Request::Fork(sibling.clone()).digest();
    let pool = pool("p");
    let tier = Tier::Standard;
    let record = RetryRecord {
        request: request.clone(), planned: Some(child), outcome: None, expires_at: i64::MAX,
        fork: Some(ForkRetry { pool: pool.clone(), tier }),
    };
    assert!(matches!(registers.retries().put_retry(api.cell.retry_pool(), &id, None, &record).await.unwrap(),
        PutOutcome::Applied(_)));
    let named = NamedRecord {
        feed_key: sibling.feed_key.to_vec(),
        provisioned: Some(Provisioned { owner: id, request, pool, tier, history: child.0, access: TenantAccess::Hidden, is_fork: true }),
        ..NamedRecord::new(child.to_string())
    };
    assert!(matches!(registers.shared().named_records().create_named(&Cell::new("c"), child, &named).await.unwrap(),
        PutOutcome::Applied(_)));

    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(backend.fork(first.clone()).await, Err(Reason::Unavailable(Empty {})));
    assert_eq!(backend.fork(replay(&first)).await.unwrap().database_id, first.child_database_id);
    assert_eq!(backend.fork(replay(&sibling)).await, Err(Reason::Unavailable(Empty {})));
    assert!(matches!(local.node.db(child).head().await, Err(logkeeper_contract::Refusal::NotFound)));

    let wrong_feed = proto::ForkRequest { feed_key: Bytes::from_static(b"custody/other"), ..replay(&sibling) };
    assert_eq!(backend.fork(wrong_feed).await, Err(Reason::KeyConflict(Empty {})));
    assert_eq!(api.bind("bob").fork(replay(&sibling)).await, Err(Reason::NoDecision(Empty {})));
}

fn prefix_range(prefix: &[u8]) -> proto::ByteRange {
    let range = rtdb_value::lineage::ForkKeyRange::prefix(prefix);
    proto::ByteRange { start: range.start.into(), end: range.end.map(Into::into) }
}

#[tokio::test]
async fn a_filtered_fork_replays_the_same_receipt_and_binds_the_filter_to_its_retry_key() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = backend.create(create("orders", 1)).await.unwrap();
    let mut fork = exact_fork(&local.node, "orders", db_of(&parent.database_id), 2).await;
    fork.key_ranges = vec![prefix_range(b"left/"), prefix_range(b"middle/")];

    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(backend.fork(fork.clone()).await, Err(Reason::Unavailable(Empty {})));
    let receipt = backend.fork(replay(&fork)).await.unwrap();
    assert_eq!(receipt.database_id, fork.child_database_id);
    assert_eq!(receipt.at, fork.parent_cut);
    assert_eq!(receipt.sealed, fork.parent_seal);
    let evidence = receipt.birth.as_ref().unwrap();
    let birth = crate::protocol::seal_evidence::verify_fork_birth(evidence).unwrap();
    assert_eq!(birth.cut.child, db_of(&fork.child_database_id).0);
    assert!(birth.filter_digest.is_some());
    for clear in [b"left/".as_slice(), b"middle/".as_slice()] {
        assert!(!receipt.encode_to_vec().windows(clear.len()).any(|window| window == clear));
    }
    let (genesis, batch) = crate::protocol::seal_evidence::decode(evidence.sealed.as_ref().unwrap(), None).unwrap();
    let batch = batch.unwrap();
    let child = local.node.db(db_of(&fork.child_database_id));
    let original = child.segments.plain_batch(&logkeeper_contract::SegmentRef::new(genesis), batch.last).await.unwrap();
    assert!(batch.reseals(&original.seal));
    assert_eq!(backend.fork(replay(&fork)).await, Ok(receipt.clone()));
    assert_eq!(backend.fork(fork.clone()).await, Ok(receipt));
    fork.key_ranges = vec![prefix_range(b"right/")];
    assert_eq!(backend.fork(replay(&fork)).await, Err(Reason::KeyConflict(Empty {})));
}

#[tokio::test]
async fn a_fork_cut_with_another_system_time_cannot_adopt_the_child() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = backend.create(create("orders", 1)).await.unwrap();
    let mut fork = exact_fork(&local.node, "orders", db_of(&parent.database_id), 2).await;
    let cut = fork.parent_cut.as_mut().unwrap();
    cut.time_micros = cut.time_micros.map(|time| time + 1);
    let child = db_of(&fork.child_database_id);
    assert!(matches!(backend.fork(fork).await, Err(Reason::InvalidRequest(_))));
    assert!(matches!(local.node.log.database(child.0).head().await, Err(logkeeper_contract::Refusal::NotFound)));
}

#[tokio::test]
async fn a_fork_stays_hidden_until_the_ordering_principal_attaches_it() {
    let registers = Registers::new(Arc::new(NodeRegisters(Arc::new(MemoryStore::default()))));
    let (api, local) = local(&registers);
    let cell = Cell::new("c");
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let fork = exact_fork(&local.node, "orders", db_of(&created.database_id), 2).await;
    let receipt = backend.fork(fork.clone()).await.unwrap();
    let child = db_of(&receipt.database_id);
    let edge = rtdb_cell::edge::Edge::new(registers.clone(), cell.clone(), std::time::Duration::ZERO, None,
        &rtdb_testkit::TestHostClock);
    assert!(edge.resolve("copy").await.is_err());
    assert!(!registers.shared().named_records().admits(&cell, child, Some("alice")).await.unwrap());
    let birth = registers.shared().named_records().named(&cell, child).await.unwrap().unwrap();

    let attach = attach(&fork, "copy");
    assert!(api.bind("bob").attach(attach.clone()).await.is_err());
    let attached = backend.attach(attach.clone()).await.unwrap();
    assert_eq!(attached.scope, receipt.scope);
    assert_eq!(edge.resolve("copy").await.unwrap().db, child);
    assert!(registers.shared().named_records().admits(&cell, child, Some("alice")).await.unwrap());
    assert!(!registers.shared().named_records().admits(&cell, child, Some("bob")).await.unwrap());
    assert_eq!(registers.shared().named_records().named(&cell, child).await.unwrap(), Some(birth));
    assert_eq!(backend.attach(attach).await, Ok(attached));
}

async fn expire_retry_timers(api: &LifecycleApi, local: &Local, registers: &Registers, now: i64) -> usize {
    use rtdb_cell::registers::due::DueKind;
    let pool = api.cell.retry_pool();
    let runner = local.node.lifecycle.due_timers_with_retries(100, Arc::clone(&api.cell));
    let timers = registers.timers();
    let mut settled = 0;
    for (shard, _) in timers.shards(pool).await.unwrap() {
        for work in timers.due(pool, &shard, now, 64).await.unwrap() {
            if work.marker.kind == DueKind::RetryExpiry && runner.fire(&work.marker, now).await.is_ok() {
                settled += 1;
            }
        }
    }
    settled
}

#[tokio::test]
async fn a_fork_key_expires_by_store_time_and_cannot_be_readmitted() {
    let (registers, storage) = (registers(), Arc::new(FakeStorage::default()));
    let (shared, _, local, api) = loss_cell(&registers, &storage, SealFault::None);
    let parent = created_n(&api).await;
    shared.set_time(20_000_000);
    let fork = exact_fork(&local.node, "n", parent, 2).await;
    let backend = api.bind("alice");
    let receipt = backend.fork(fork.clone()).await.unwrap();
    let id = RetryId::new("alice", &fork.retry_key);
    let until = registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().unwrap().value.expires_at;
    expire_retry_timers(&api, &local, &registers, until).await;
    assert_eq!(backend.fork(replay(&fork)).await, Ok(receipt));

    shared.set_time(until.saturating_add(1000).saturating_mul(1000));
    expire_retry_timers(&api, &local, &registers, until).await;
    assert!(registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().is_none());
    assert_eq!(backend.fork(replay(&fork)).await, Err(Reason::ForkNeverAdmitted(Empty {})));
    assert_eq!(backend.fork(fork.clone()).await, Err(Reason::ForkNeverAdmitted(Empty {})));
    assert_eq!(backend.attach(attach(&fork, "copy")).await, Err(Reason::ForkNeverAdmitted(Empty {})));
    let mut older = replay(&fork);
    let mut key = [42; 16];
    key[..8].copy_from_slice(&(until - rtdb_cell::lifecycle::millis(RETRY_FOR) - 1).to_be_bytes());
    older.retry_key = Bytes::copy_from_slice(&key);
    assert_eq!(backend.fork(older).await, Err(Reason::ForkNeverAdmitted(Empty {})));
    let marker = rtdb_cell::registers::retry::RetryTimer { pool: api.cell.retry_pool().clone(), at: until, id }.marker();
    assert!(registers.timers().markers_of(api.cell.retry_pool(), &marker.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn replay_fork_with_no_record_settles_and_removes_its_due_marker() {
    let registers = registers();
    let (api, local) = local(&registers);
    let id = RetryId::new("alice", &retry_key(2));
    let timer = rtdb_cell::registers::retry::RetryTimer { pool: api.cell.retry_pool().clone(), at: 50, id: id.clone() };
    let marker = timer.marker();
    registers.timers().arm(&marker, "control").await.unwrap();
    let runner = local.node.lifecycle.due_timers_with_retries(100, Arc::clone(&api.cell));
    assert_eq!(runner.pass_prefix(marker.prefix(), 50).await.unwrap(), 1);
    assert!(registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().is_none());
    assert!(registers.timers().markers_of(api.cell.retry_pool(), &marker.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn retry_records_expire_by_their_timer() {
    let registers = registers();
    let (api, local) = local(&registers);
    api.bind("alice").create(create("orders", 1)).await.expect("create");
    let id = RetryId::new("alice", &retry_key(1));
    assert!(registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().is_some());
    assert_eq!(expire_retry_timers(&api, &local, &registers, SystemClock.unix_millis()).await, 0, "not due yet");
    let later = SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR) + 1;
    assert_eq!(expire_retry_timers(&api, &local, &registers, later).await, 1);
    assert!(registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().is_none());
    // The key is free again: another request under it acts.
    api.bind("alice").create(create("invoices", 1)).await.expect("a new request under an expired key");
}

/// A database named `n` in pool `p`, bound to `db`, as the registers resolve an adapter id.
async fn bound(registers: &Registers, db: Db) {
    registers.routes().claim_route(&Cell::new("c"), "n", &pool("p"), Tier::Standard).await.unwrap();
    registers.shared().named_records().create_named(&Cell::new("c"), db, &NamedRecord::new("n")).await.unwrap();
    registers.names().put_name(&pool("p"), "n", None, &NameRecord::bound(db)).await.unwrap();
}

fn scripted(registers: &Registers, outcome: Answered) -> Arc<LifecycleApi> {
    LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::new(Scripted(outcome)), options(), &rtdb_testkit::TestHostClock)
}

fn drop_request(db: Db, key: u8) -> proto::DropRequest {
    scoped_drop(db, 1, key)
}

fn scoped_drop(db: Db, writer_epoch: u64, key: u8) -> proto::DropRequest {
    proto::DropRequest {
        scope: Some(proto::ScopeRef { database_id: super::wire(db), writer_epoch }), retry_key: retry_key(key), caller_label: Bytes::new(),
    }
}

fn scoped_restore(db: Db, writer_epoch: u64, position: u64, key: u8) -> proto::RestoreRequest {
    proto::RestoreRequest {
        scope: Some(proto::ScopeRef { database_id: super::wire(db), writer_epoch }),
        to: Some(proto::Cut { database_id: super::wire(db), position, time_micros: cut_time_at(position) }),
        retry_key: retry_key(key), keep_undone: None,
    }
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
    let api = scripted(&registers, Answered::Redirect { writer: rtdb_cell::edge::writer_digest(key(2)) });
    assert_eq!(api.bind("a").drop_database(drop_request(db, 2)).await,
        Err(Reason::Redirect(Redirect { node: Some("w".into()), addr: Some("w:7000".into()) })));

    // Elsewhere{pool} is Gone{MOVED, rescope.pool}.
    let api = scripted(&registers, Answered::Elsewhere { pool: Pool::new("b") });
    assert_eq!(api.bind("a").drop_database(drop_request(db, 3)).await, Err(gone_with(GoneCause::Moved, Some("b"), None)));

    // Gone, with the name dropped, is Gone{DROPPED}.
    let observed = registers.names().name(&pool("p"), "n").await.unwrap();
    registers.names().put_name(&pool("p"), "n", observed.as_ref(), &NameRecord::Dropped { db }).await.unwrap();
    let api = scripted(&registers, Answered::Gone);
    assert_eq!(api.bind("a").drop_database(drop_request(db, 4)).await, Err(Reason::Gone(Gone { cause: GoneCause::Dropped.into(), current_scope: None, rescope: None })));

    // A declared loss: `named/` keeps the loss, so the lost database is Gone{LOST} to the successor, with the prefix they
    // share, even once the name binds another database.
    let lost = Db(uuid::Uuid::from_u128(2));
    let successor = Db(uuid::Uuid::from_u128(3));
    let cell = Cell::new("c");
    let surviving = SurvivingCut { position: 9, time_micros: Some(900) };
    registers.routes().claim_route(&cell, "l", &pool("p"), Tier::Standard).await.unwrap();
    registers.names().put_name(&pool("p"), "l", None, &NameRecord::bound(successor)).await.unwrap();
    let loss = LossRecord { successor, surviving, stage: LossStage::Decided };
    registers.shared().named_records().create_named(&cell, lost, &NamedRecord { loss: Some(loss), ..NamedRecord::new("l") }).await.unwrap();
    let lost_to = Err(Reason::Gone(Gone {
        current_scope: None,
        cause: GoneCause::Lost.into(),
        rescope: Some(Rescope {
            pool: None,
            database_id: Some(Bytes::copy_from_slice(successor.0.as_bytes())),
            surviving_prefix: Some(proto::Cut { database_id: Bytes::copy_from_slice(lost.0.as_bytes()), position: 9, time_micros: Some(900) }),
        }),
    }));
    assert_eq!(api.bind("a").drop_database(drop_request(lost, 5)).await, lost_to);
    let observed = registers.names().name(&pool("p"), "l").await.unwrap();
    registers.names().put_name(&pool("p"), "l", observed.as_ref(), &NameRecord::bound(Db(uuid::Uuid::from_u128(4)))).await.unwrap();
    assert_eq!(api.bind("a").drop_database(drop_request(lost, 7)).await, lost_to, "the loss outlives the name's next binding");

    // An id no `named/` record knows is Gone with no cause.
    assert_eq!(api.bind("a").drop_database(drop_request(Db(uuid::Uuid::from_u128(77)), 6)).await,
        Err(Reason::Gone(Gone { cause: GoneCause::Unspecified.into(), current_scope: None, rescope: None })));
}

#[tokio::test]
async fn a_lost_create_reply_never_resolves_the_reserved_id_after_a_rebind() {
    let registers = registers();
    let (api, local) = local(&registers);
    let cell = Cell::new("c");
    let request = create("orders", 1);
    let old = db_of(&request.database_id);
    local.fail_after_acting.store(1, Ordering::SeqCst);
    assert_eq!(api.bind("alice").create(request.clone()).await, Err(Reason::Unavailable(Empty {})));
    assert!(registers.routes().route(&cell, "orders").await.unwrap().is_none());

    local.node.lifecycle.drop_name("orders").await.unwrap();
    let rebound = api.bind("alice").create(create("orders", 2)).await.unwrap();
    assert_eq!(api.bind("bob").drop_database(drop_request(old, 3)).await,
        Err(gone_with(GoneCause::Rebound, None, Some(db_of(&rebound.database_id)))));
    let stray = Db(uuid::Uuid::from_u128(42));
    rtdb_cell::control::name_database(&registers, &cell, &pool("p"), stray, "orders").await.unwrap();
    assert!(registers.shared().named_records().named(&cell, stray).await.unwrap().is_none());
}

#[tokio::test]
async fn a_stale_named_entry_after_a_drop_answers_dropped() {
    let registers = registers();
    let (api, local) = local(&registers);
    let created = api.bind("alice").create(create("orders", 1)).await.expect("create");
    let db = db_of(&created.database_id);
    assert_eq!(registers.shared().named_records().named(&Cell::new("c"), db).await.unwrap().unwrap().value.name, "orders");
    // Dropped outside the API: the hint stays.
    local.node.lifecycle.drop_name("orders").await.expect("drop");
    let restore = scoped_restore(db, created.scope.as_ref().unwrap().r#ref.as_ref().unwrap().writer_epoch, 0, 2);
    assert_eq!(api.bind("alice").restore(restore).await, Err(crate::protocol::gone(GoneCause::Dropped)));
    assert_eq!(api.bind("alice").drop_database(drop_request(db, 3)).await, Err(crate::protocol::gone(GoneCause::Dropped)));
}

/// Two nodes of pool `p` over one log: `x` writes, `o` answers the control process's acts through the lifecycle API.
fn loss_cell(registers: &Registers, storage: &Arc<FakeStorage>, fault: SealFault) -> (SharedLog, Node, Arc<Local>, Arc<LifecycleApi>) {
    let shared = SharedLog::default();
    let x = node(registers, storage, vec![(pool("p"), shared.as_writer(key(1)))], "x", key(1));
    let o = node(registers, storage, vec![(pool("p"), shared.as_writer(key(3)))], "o", key(3));
    let local = Local::on(o, fault);
    let api = LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::clone(&local) as Arc<dyn Acts>, options(), &rtdb_testkit::TestHostClock);
    (shared, x, local, api)
}

/// `db`, flushed and then awake on `x`, whose writer died; with `keepers_lost`, so did two of its keepers, which the
/// claim names either way.
async fn awake_then_silenced(shared: &SharedLog, x: &Node, db: Db, keepers_lost: bool) -> LossClaim {
    parked_checkpoint(x, db).await;
    assert_eq!(x.lifecycle.wake(db, false).await.expect("wake"), rtdb_cell::decide::Outcome::Writing { db });
    let Head::Hot { genesis, .. } = head(&x.log, db).await.value else { panic!("awake") };
    shared.silence(key(1));
    if keepers_lost { shared.lose_quorum(genesis.id()); }
    LossClaim {
        keepers: genesis.members[..2].iter().map(|member| format!("{:x}", member.keeper.0)).collect(),
        terminated: evidence().terminated, statement: evidence().statement, confirmed: true,
    }
}

/// `n`, created through the API.
async fn created_n(api: &Arc<LifecycleApi>) -> Db {
    db_of(&api.bind("alice").create(create("n", 1)).await.expect("create").database_id)
}

fn lost_to(db: Db, successor: Db) -> Result<proto::Dropped, Reason> {
    Err(Reason::Gone(Gone {
        current_scope: None,
        cause: GoneCause::Lost.into(),
        rescope: Some(Rescope {
            pool: None,
            database_id: Some(Bytes::copy_from_slice(successor.0.as_bytes())),
            surviving_prefix: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(db.0.as_bytes()),
                position: ROOT_CUT.position,
                time_micros: ROOT_CUT.time_micros,
            }),
        }),
    }))
}

#[tokio::test]
async fn a_loss_sealed_before_a_crash_answers_lost_with_its_prefix_and_a_retry_decides_it() {
    let (registers, storage, cell) = (registers(), Arc::new(FakeStorage::default()), Cell::new("c"));
    let (shared, x, local, api) = loss_cell(&registers, &storage, SealFault::LoseAnswer);
    let db = created_n(&api).await;
    let claim = awake_then_silenced(&shared, &x, db, true).await;

    let crashed = declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.unwrap_err();
    assert_eq!(crashed.code, "rtdb.multi/peer-io", "the seal ran, and its answer was lost");
    let pending = registers.shared().named_records().named(&cell, db).await.unwrap().unwrap().value.loss.expect("recorded before the seal");
    assert_eq!((pending.stage, pending.surviving), (LossStage::Pending, ROOT_CUT));
    assert!(matches!(head(&local.node.log, db).await.value, Head::End { cause: EndCause::Lost { .. }, .. }), "sealed");
    assert_eq!(api.bind("a").drop_database(drop_request(db, 11)).await, lost_to(db, pending.successor), "a pending loss the name reached is LOST");

    local.fault(SealFault::None);
    let retried = declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.expect("retried");
    assert_eq!(retried.0, rtdb_cell::decide::Outcome::Created { db: pending.successor }, "the same successor, not another");
    assert_scope(&retried.1.as_ref().map(super::scope_proto), pending.successor, head(&local.node.log, pending.successor).await.version.0);
    let decided = registers.shared().named_records().named(&cell, db).await.unwrap().unwrap().value.loss.expect("kept");
    assert_eq!(decided, LossRecord { stage: LossStage::Decided, ..pending });
    assert_eq!(registers.shared().named_records().named(&cell, pending.successor).await.unwrap().unwrap().value.succeeds, Some(db));
    assert_eq!(api.bind("a").drop_database(drop_request(db, 12)).await, lost_to(db, pending.successor), "the same answer once decided");
}

#[tokio::test]
async fn a_loss_retried_after_a_crash_before_its_seal_resumes_the_same_successor_and_prefix() {
    let (registers, storage, cell) = (registers(), Arc::new(FakeStorage::default()), Cell::new("c"));
    let (shared, x, local, _api) = loss_cell(&registers, &storage, SealFault::Crash);
    let db = created_n(&_api).await;
    let claim = awake_then_silenced(&shared, &x, db, true).await;

    declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.unwrap_err();
    let pending = registers.shared().named_records().named(&cell, db).await.unwrap().unwrap().value.loss.expect("recorded");
    assert!(matches!(head(&local.node.log, db).await.value, Head::Hot { .. }), "nothing sealed");

    local.fault(SealFault::None);
    let retried = declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.expect("retried");
    assert_eq!(retried.0, rtdb_cell::decide::Outcome::Created { db: pending.successor });
    assert_eq!(*storage.successors.lock(), vec![pending.successor], "one D′, prepared once");
    assert_eq!(registers.shared().named_records().named(&cell, db).await.unwrap().unwrap().value.loss,
        Some(LossRecord { stage: LossStage::Decided, ..pending }), "the same birth cut");
}

/// A refused seal leaves nothing of the `D′` its prepare made: no `named/` record, an ended head, no `fork` timer, and
/// its disposal run.
async fn assert_successor_disposed(registers: &Registers, storage: &Arc<FakeStorage>, local: &Local, db: Db) {
    let cell = Cell::new("c");
    let successors = storage.successors.lock().clone();
    let [successor] = successors.as_slice() else { panic!("one D′ was made: {successors:?}") };
    assert_eq!(registers.shared().named_records().named(&cell, db).await.unwrap().unwrap().value.loss, None, "the pending loss is forgotten");
    assert!(registers.shared().named_records().named(&cell, *successor).await.unwrap().is_none(), "D′'s named/ record is gone");
    assert!(matches!(head(&local.node.log, *successor).await.value, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty()), "D′ ended by a drop");
    let mut kinds: Vec<String> = registers.timers().markers_of(&pool("p"), &successor.to_string()).await.unwrap()
        .into_iter().map(|marker| format!("{:?}", marker.kind)).collect();
    kinds.sort();
    assert_eq!(kinds, ["Dispose", "Dispose", "ForkEdge"], "only its immediate disposal, drop expiry, and edge timers are left");
    let runner = local.node.lifecycle.due_timers(100);
    cell::fire_disposals(registers, &runner, &pool("p"), *successor).await;
    assert_eq!(*storage.disposed.lock(), vec![*successor], "D′ is disposed");
}

#[tokio::test]
async fn a_loss_refused_not_lost_disposes_of_its_prepared_successor() {
    let (registers, storage, cell) = (registers(), Arc::new(FakeStorage::default()), Cell::new("c"));
    let (shared, x, local, api) = loss_cell(&registers, &storage, SealFault::None);
    let db = created_n(&api).await;
    let claim = awake_then_silenced(&shared, &x, db, false).await;
    let refused = declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell::decide::NOT_LOST);
    assert_successor_disposed(&registers, &storage, &local, db).await;
}

#[tokio::test]
async fn a_loss_whose_successor_ended_first_disposes_of_it() {
    let (registers, storage, cell) = (registers(), Arc::new(FakeStorage::default()), Cell::new("c"));
    let (shared, x, local, api) = loss_cell(&registers, &storage, SealFault::EndSuccessorFirst);
    let db = created_n(&api).await;
    let claim = awake_then_silenced(&shared, &x, db, true).await;
    let refused = declare_loss(&registers, &cell, local.as_ref(), &pool("p"), "n", &claim).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell::decide::LOSS_SUCCESSOR_ENDED);
    assert!(matches!(head(&local.node.log, db).await.value, Head::Hot { .. }), "nothing sealed");
    assert_successor_disposed(&registers, &storage, &local, db).await;
}

#[tokio::test]
async fn dropping_an_attached_child_preserves_the_original_fork_receipt_until_expiry() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let fork = exact_fork(&local.node, "orders", db_of(&created.database_id), 2).await;
    let receipt = backend.fork(fork.clone()).await.unwrap();
    backend.attach(attach(&fork, "copy")).await.unwrap();
    let db = db_of(&receipt.database_id);
    let epoch = local.node.lifecycle.serving_scope(db).await.unwrap().r#ref.writer_epoch;
    backend.drop_database(scoped_drop(db, epoch, 3)).await.unwrap();
    assert_eq!(backend.fork(replay(&fork)).await, Ok(receipt));
}

/// A pool whose node answers every act with one terminal answer, recording the acts it was sent.
struct TerminalScripted {
    answer: Option<wire::TerminalAnswer>,
    acts: std::sync::Mutex<Vec<Act>>,
}

impl Acts for TerminalScripted {
    fn act<'a>(&'a self, _pool: &'a Pool, _db: Option<Db>, act: &'a Act) -> Fut<'a, Acted> {
        self.acts.lock().unwrap().push(act.clone());
        let acted = Acted {
            outcome: Answered::Done, kept: None, points: None, restored: None, restore_to: None, cut_time_micros: None, surviving: None,
            bound_at: None, terminal: self.answer.clone(), sealed: None, suspension: None, scope: None, fork_time_micros: None, undone: None,
        };
        Box::pin(async move { Ok(acted) })
    }

    fn writer<'a>(&'a self, _pool: &'a Pool, _writer: KeyDigest) -> Fut<'a, Option<NodeRef>> { Box::pin(async { Ok(None) }) }
}

fn seal_terminal_request(db: Db, successor: Db, mode: proto::LifecycleMode) -> proto::SealTerminalRequest {
    proto::SealTerminalRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(wire(successor))),
        expected_head: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: 7, time_micros: Some(700) }),
        capture_digest: Bytes::from(vec![9; 32]),
        retry_key: retry_key(1),
        mode: mode.into(),
        retain_for: Some(0),
    }
}

#[tokio::test]
async fn terminal_retention_routes_a_reserved_fork_after_the_parent_is_unbound() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = db_of(&backend.create(create("orders", 1)).await.unwrap().database_id);
    let first = exact_fork(&local.node, "orders", parent, 2).await;
    let successor = db_of(&backend.fork(first.clone()).await.unwrap().database_id);
    let order = proto::SealTerminalRequest {
        expected_head: first.parent_cut.clone(), retain_for: Some(3_600),
        ..seal_terminal_request(parent, successor, proto::LifecycleMode::Order)
    };
    let sealed = backend.seal_terminal(order.clone()).await.unwrap();
    assert_eq!(local.node.lifecycle.drop_name("orders").await.unwrap(), rtdb_cell::decide::Outcome::Done);

    let held = proto::ForkRequest {
        child_database_id: Bytes::from_static(&[103; 16]), retry_key: fork_retry_key(&local.node, 3).await, ..first
    };
    assert_eq!(backend.fork(held.clone()).await.unwrap().database_id, held.child_database_id);
    assert_eq!(backend.seal_terminal(proto::SealTerminalRequest { mode: proto::LifecycleMode::ReplayOnly.into(), ..order }).await.unwrap(), sealed);
}

/// TERM-v1 through the control process: the request's decision reaches the database's node as one act (with the
/// replay flag for `REPLAY_ONLY`), and each terminal answer maps to the adapter's reply, a moved head carrying the
/// recorded time the node read. Nothing is kept under the retry key: the terminal register holds the decision.
#[tokio::test]
async fn a_terminal_seal_reaches_the_node_as_its_decision_and_each_answer_maps_to_the_adapters_reply() {
    use rtdb_store::directory::registers::terminal::{TerminalCut, TerminalDecision};
    let registers = registers();
    let (db, successor) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
    bound(&registers, db).await;
    let decision = TerminalDecision::successor(successor, TerminalCut { position: 7, time_micros: Some(700) }, [9; 32]);
    let api_answering = |answer: Option<wire::TerminalAnswer>| {
        let acts = Arc::new(TerminalScripted { answer, acts: Default::default() });
        (LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::clone(&acts) as Arc<dyn Acts>, options(), &rtdb_testkit::TestHostClock), acts)
    };
    let order = seal_terminal_request(db, successor, proto::LifecycleMode::Order);

    let (api, acts) = api_answering(Some(wire::TerminalAnswer::Sealed { decision: decision.clone(), evidence: None }));
    let sealed = api.bind("a").seal_terminal(order.clone()).await.expect("sealed");
    assert_eq!((sealed.r#final, sealed.capture_digest.as_ref()), (order.expected_head.clone(), &[9; 32][..]), "the final cut is the expected head");
    assert_eq!(sealed.cause, order.cause.as_ref().map(proto::terminal_sealed::Cause::from));
    assert!(matches!(acts.acts.lock().unwrap().as_slice(), [Act::SealTerminal { decision: asked, replay: false, .. }] if *asked == decision));
    assert!(registers.retries().retry(api.cell.retry_pool(), &RetryId::new(&Caller::Control.principal("a"), &retry_key(1))).await.unwrap().is_none(),
        "the terminal register keeps the decision, not a retry record");

    let (api, acts) = api_answering(None);
    let replay = seal_terminal_request(db, successor, proto::LifecycleMode::ReplayOnly);
    assert_eq!(api.bind("a").seal_terminal(replay).await, Err(Reason::NoDecision(Empty {})));
    assert!(acts.acts.lock().unwrap().is_empty());

    let (api, _) = api_answering(Some(wire::TerminalAnswer::HeadMoved { position: 9, time_micros: Some(900) }));
    let moved = proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: 9, time_micros: Some(900) };
    assert_eq!(api.bind("a").seal_terminal(order.clone()).await,
        Err(Reason::HeadMoved(proto::refusal::HeadMoved { head: Some(moved), head_version: 0, held: None })), "a moved head carries its recorded time");

    let other_db = Db(uuid::Uuid::from_u128(3));
    let other = TerminalDecision::successor(other_db, decision.expected, decision.capture_digest);
    let (api, _) = api_answering(Some(wire::TerminalAnswer::Terminal(other)));
    assert_eq!(api.bind("a").seal_terminal(order.clone()).await, Err(Reason::Terminal(proto::refusal::Terminal {
        successor_database_id: wire(other_db), r#final: order.expected_head.clone(),
    })), "the decision that stands");

    let (api, acts) = api_answering(Some(wire::TerminalAnswer::Sealed { decision: decision.clone(), evidence: None }));
    let short = proto::SealTerminalRequest { capture_digest: Bytes::from(vec![9; 31]), ..order };
    assert!(matches!(api.bind("a").seal_terminal(short).await, Err(Reason::InvalidRequest(_))), "a malformed decision is refused");
    assert!(acts.acts.lock().unwrap().is_empty(), "and reaches no node");
}

/// An expected head at which no batch assigned a time, as an empty log's, is a decision with no time rather than a
/// malformed request: the node checks that its head reads none there, and the final cut carries none either.
#[tokio::test]
async fn a_terminal_seal_of_a_head_with_no_recorded_time_is_decided_with_none() {
    use rtdb_store::directory::registers::terminal::{TerminalCut, TerminalDecision};
    let registers = registers();
    let (db, successor) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
    bound(&registers, db).await;
    let decision = TerminalDecision::successor(successor, TerminalCut { position: 0, time_micros: None }, [9; 32]);
    let acts = Arc::new(TerminalScripted { answer: Some(wire::TerminalAnswer::Sealed { decision: decision.clone(), evidence: None }), acts: Default::default() });
    let api = LifecycleApi::for_test(registers.clone(), Cell::new("c"), Arc::clone(&acts) as Arc<dyn Acts>, options(), &rtdb_testkit::TestHostClock);
    let untimed = proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: 0, time_micros: None };
    let order = proto::SealTerminalRequest {
        expected_head: Some(untimed.clone()), ..seal_terminal_request(db, successor, proto::LifecycleMode::Order)
    };

    let sealed = api.bind("a").seal_terminal(order).await.expect("sealed");
    assert_eq!(sealed.r#final, Some(untimed), "the final cut is the expected head, with no time");
    assert!(matches!(acts.acts.lock().unwrap().as_slice(), [Act::SealTerminal { decision: asked, .. }] if *asked == decision));
}

#[tokio::test]
async fn a_fork_below_a_sealed_parents_floor_returns_cut_retired() {
    use rtdb_log::restorable_floor::RestorableFloor;

    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = db_of(&backend.create(create("orders", 1)).await.unwrap().database_id);
    let retired = exact_fork(&local.node, "orders", parent, 2).await;

    local.node.lifecycle.wake(parent, false).await.unwrap();
    let writer = local.node.writer_of(parent);
    writer.append(writer.segment().genesis.base,
        vec![logkeeper_contract::Record::plain(Bytes::from_static(b"closing batch"), [0; 32])]).await.unwrap();
    let closing = exact_fork(&local.node, "orders", parent, 3).await;
    let cut = closing.parent_cut.clone().unwrap();
    let successor = db_of(&backend.fork(closing).await.unwrap().database_id);
    let log = local.node.db(parent);
    let floor = RestorableFloor { position: cut.position, time_micros: cut.time_micros };
    log.raise_restorable_floor(log.observe_head().await.unwrap(), floor).await.unwrap();
    let sealed = backend.seal_terminal(proto::SealTerminalRequest {
        expected_head: Some(cut), retain_for: Some(60),
        ..seal_terminal_request(parent, successor, proto::LifecycleMode::Order)
    }).await.unwrap();
    assert_eq!(sealed.retain_for, Some(60));

    let refusal = Err(Reason::CutRetired(proto::refusal::CutRetired { cut: retired.parent_cut.clone() }));
    assert_eq!(backend.fork(retired.clone()).await, refusal);
    assert_eq!(backend.fork(retired).await, refusal);
}

#[tokio::test]
async fn a_split_checks_each_reserved_birth_then_ends_the_parent_and_replays_its_receipt() {
    use logkeeper_contract::{EndCause, Ending, Next, Record, Refusal, WriteError};
    use proto::{refusal::split_child_rejected::Cause, seal_terminal_request};
    use crate::protocol::seal_evidence;

    let digest = |receipt: proto::Forked| {
        let birth = seal_evidence::verify_fork_birth(receipt.birth.as_ref().unwrap()).unwrap();
        Bytes::copy_from_slice(&birth.filter_digest.unwrap().0)
    };

    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let parent = db_of(&backend.create(create("orders", 1)).await.unwrap().database_id);
    let (left, right) = (prefix_range(b"left/"), prefix_range(b"right/"));

    let mut early = exact_fork(&local.node, "orders", parent, 2).await;
    early.key_ranges = vec![left.clone()];
    let early_digest = digest(backend.fork(early.clone()).await.unwrap());

    local.node.lifecycle.wake(parent, false).await.unwrap();
    let writer = local.node.writer_of(parent);
    let advanced = writer.append(writer.segment().genesis.base,
        vec![Record::plain(Bytes::from_static(b"closing batch"), [0; 32])]).await.unwrap().end;
    let mut first = exact_fork(&local.node, "orders", parent, 3).await;
    first.key_ranges = vec![left.clone()];
    let left_digest = digest(backend.fork(first.clone()).await.unwrap());

    let mut second = first.clone();
    second.child_database_id = Bytes::from_static(&[104; 16]);
    second.retry_key = fork_retry_key(&local.node, 4).await;
    second.key_ranges = vec![right.clone()];
    let right_digest = digest(backend.fork(second.clone()).await.unwrap());

    let child = |id, digest| proto::SplitChild { database_id: id, filter_digest: digest };
    let request = |last| proto::SealTerminalRequest {
        expected_head: first.parent_cut.clone(),
        retain_for: Some(35 * 86_400),
        cause: Some(seal_terminal_request::Cause::Split(proto::TerminalSplit {
            children: vec![child(first.child_database_id.clone(), left_digest.clone()), last],
            source: None,
        })),
        ..seal_terminal_request(parent, parent, proto::LifecycleMode::Order)
    };
    for (id, requested_digest, cause) in [
        (Bytes::from_static(&[6; 16]), right_digest.clone(), Cause::NotReserved),
        (early.child_database_id, early_digest, Cause::WrongCut),
        (second.child_database_id.clone(), left_digest.clone(), Cause::WrongFilter),
    ] {
        let asked = request(child(id.clone(), requested_digest));
        assert_eq!(backend.seal_terminal(asked).await,
            Err(Reason::SplitChildRejected(proto::refusal::SplitChildRejected { child_database_id: id, cause: cause.into() })));
        assert!(matches!(head(&local.node.log, parent).await.value, Head::Cold(..)));
    }

    let order = request(child(second.child_database_id, right_digest.clone()));
    let sealed = backend.seal_terminal(order.clone()).await.unwrap();
    assert_eq!(sealed.r#final, order.expected_head);
    assert_eq!(sealed.retain_for, order.retain_for);
    assert_eq!(sealed.cause, order.cause.as_ref().map(proto::terminal_sealed::Cause::from));
    let Some(proto::terminal_sealed::Evidence::Exact(exact)) = &sealed.evidence else { panic!("split receipt has Exact evidence"); };
    let (genesis, batch) = seal_evidence::decode(exact, None).unwrap();
    assert_eq!(genesis.db.db.0, parent.0.as_u128());
    assert!(rtdb_log::writer_seal::VerifiedSeal::verify(&genesis, &batch.unwrap()).unwrap().holds(advanced));

    let log = local.node.db(parent);
    let ended = log.head().await.unwrap();
    let Head::End { end, cause: EndCause::Split { successors }, .. } = &ended.value else { panic!("parent has a split end"); };
    assert_eq!((*end, successors.len()), (advanced, 2));
    assert_eq!(successors.iter().map(|(_, digest)| digest.as_slice()).collect::<Vec<_>>(),
        vec![left_digest.as_ref(), right_digest.as_ref()]);
    let receipt_bytes = sealed.encode_to_vec();
    let register_bytes = logkeeper_contract::HeadRecord {
        db: log.db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(log.db.db),
        version: ended.version, nonce: 0, head: ended.value.clone(), annex: Bytes::new(),
    }.bytes();
    for clear in [&left, &right] {
        assert!(!receipt_bytes.windows(clear.len()).any(|window| window == clear.as_ref()));
        assert!(!register_bytes.windows(clear.len()).any(|window| window == clear.as_ref()));
    }
    assert!(matches!(writer.append(logkeeper_contract::Lsn(advanced.0 + 1), vec![Record::plain(Bytes::from_static(b"too late"), [0; 32])]).await,
        Err(WriteError::Definite(Refusal::Ended { .. }))));
    let closing_again = Next::End(Ending::Split { expected_end: *end, successors: successors.iter().rev().cloned().collect() });
    assert!(matches!(log.heads.seal(&log.db, ended.version, closing_again).await,
        Err(WriteError::Definite(Refusal::Ended { .. }))));
    assert!(matches!(log.maintenance.fence(writer.segment()).await, Err(WriteError::Definite(Refusal::Ended { .. }))));
    assert_eq!(backend.seal_terminal(seal_terminal_request(parent, db_of(&first.child_database_id), proto::LifecycleMode::Order)).await,
        Err(gone(GoneCause::Ended)));
    let replay = proto::SealTerminalRequest { mode: proto::LifecycleMode::ReplayOnly.into(), ..order.clone() };
    assert_eq!(backend.seal_terminal(replay.clone()).await, Ok(sealed.clone()));
    assert_eq!(local.node.lifecycle.drop_name("orders").await.unwrap(), Outcome::Done);
    let old_pool = api.bind_for(Caller::Pool(pool("p")), "alice");
    let replayed = old_pool.seal_terminal(replay.clone()).await.unwrap();
    assert_eq!(replayed.encode_to_vec(), sealed.encode_to_vec());
    let fresh = proto::SealTerminalRequest { capture_digest: Bytes::from_static(&[8; 32]), ..order };
    assert_eq!(old_pool.seal_terminal(fresh).await, Err(gone(GoneCause::Dropped)));
    let decision = super::terminal_decision(&replay).unwrap();
    assert!(matches!(local.node.lifecycle.seal_terminal("orders", decision, true).await.unwrap(),
        (Outcome::Done, Some(wire::TerminalAnswer::Sealed { evidence: Some(_), .. }))));

    let cell = Cell::new("c");
    let routes = registers.routes();
    let old_route = routes.route(&cell, "orders").await.unwrap().unwrap();
    let new_pool = pool("new");
    let rebound = Db(uuid::Uuid::from_u128(22));
    assert!(registers.names().put_name(&new_pool, "orders", None, &NameRecord::bound(rebound)).await.unwrap().applied().is_some());
    assert!(routes.put_route(&cell, "orders", Some(&old_route.tag),
        &rtdb_cell::registers::route::RouteRecord::new(new_pool.clone(), Tier::Standard))
        .await.unwrap().applied().is_some());
    assert_eq!(old_pool.seal_terminal(replay.clone()).await.unwrap().encode_to_vec(), sealed.encode_to_vec());
    assert_eq!(api.bind_for(Caller::Pool(new_pool), "alice").seal_terminal(replay).await, Err(Reason::Forbidden(Empty {})));
}

#[tokio::test]
async fn a_split_can_replace_one_leaf_with_a_filtered_fork_at_its_ancestor_cut() {
    use proto::{refusal::split_child_rejected::Cause, seal_terminal_request};

    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let ancestor = db_of(&backend.create(create("ancestor", 1)).await.unwrap().database_id);
    let mut leaf = exact_fork(&local.node, "ancestor", ancestor, 2).await;
    leaf.key_ranges = vec![prefix_range(b"left/")];
    backend.fork(leaf.clone()).await.unwrap();
    let closing = db_of(&backend.attach(attach(&leaf, "leaf")).await.unwrap().database_id);

    let child = |receipt: proto::Forked| {
        let birth = crate::protocol::seal_evidence::verify_fork_birth(receipt.birth.as_ref().unwrap()).unwrap();
        proto::SplitChild {
            database_id: receipt.database_id,
            filter_digest: Bytes::copy_from_slice(&birth.filter_digest.unwrap().0),
        }
    };
    let replacement = proto::ForkRequest {
        child_database_id: Bytes::from_static(&[103; 16]),
        retry_key: fork_retry_key(&local.node, 3).await,
        ..leaf.clone()
    };
    let replacement = child(backend.fork(replacement).await.unwrap());
    let mut from_closing = exact_fork(&local.node, "leaf", closing, 4).await;
    from_closing.key_ranges = leaf.key_ranges.clone();
    let closing_child = child(backend.fork(from_closing.clone()).await.unwrap());
    let source = leaf.parent_cut.unwrap();
    let final_cut = from_closing.parent_cut.unwrap();
    assert!(final_cut.position > source.position);

    let order = |source, children| proto::SealTerminalRequest {
        expected_head: Some(final_cut.clone()),
        cause: Some(seal_terminal_request::Cause::Split(proto::TerminalSplit { children, source })),
        ..seal_terminal_request(closing, closing, proto::LifecycleMode::Order)
    };
    assert!(matches!(backend.seal_terminal(order(None, vec![closing_child.clone()])).await, Err(Reason::InvalidRequest(_))));
    let rejected = |child: &proto::SplitChild, cause: Cause| Err(Reason::SplitChildRejected(proto::refusal::SplitChildRejected {
        child_database_id: child.database_id.clone(), cause: cause.into(),
    }));
    assert_eq!(
        backend.seal_terminal(order(Some(source.clone()), vec![replacement.clone(), closing_child.clone()])).await,
        rejected(&closing_child, Cause::NotReserved),
    );
    for wrong_source in [
        proto::Cut { position: source.position + 1, ..source.clone() },
        proto::Cut { time_micros: source.time_micros.map(|time| time + 1), ..source.clone() },
    ] {
        assert_eq!(backend.seal_terminal(order(Some(wrong_source), vec![replacement.clone()])).await,
            rejected(&replacement, Cause::WrongCut));
    }
    let wrong_filter = proto::SplitChild { filter_digest: Bytes::from_static(&[0; 32]), ..replacement.clone() };
    assert_eq!(backend.seal_terminal(order(Some(source.clone()), vec![wrong_filter])).await,
        rejected(&replacement, Cause::WrongFilter));
    assert!(matches!(head(&local.node.log, closing).await.value, Head::Cold(..)));
    assert!(registers.shared().terminals().terminal(&Cell::new("c"), closing).await.unwrap().is_none());

    let asked = order(Some(source.clone()), vec![replacement.clone()]);
    let sealed = backend.seal_terminal(asked.clone()).await.unwrap();
    assert_eq!(sealed.r#final, Some(final_cut.clone()));
    assert_eq!(sealed.cause, asked.cause.as_ref().map(proto::terminal_sealed::Cause::from));
    let changed = order(Some(final_cut.clone()), vec![replacement]);
    local.node.lifecycle.drop_name("leaf").await.unwrap();
    let replay = |asked| proto::SealTerminalRequest { mode: proto::LifecycleMode::ReplayOnly.into(), ..asked };
    assert_eq!(backend.seal_terminal(replay(asked)).await.unwrap().encode_to_vec(), sealed.encode_to_vec());
    assert_eq!(backend.seal_terminal(replay(changed)).await, Err(gone(GoneCause::Ended)));
}

fn create_deployment(name: &str, id: Option<[u8; 16]>) -> admin::CreateDeploymentRequest {
    admin::CreateDeploymentRequest { deployment: name.into(), database_id: id.map(Vec::from) }
}

fn delete_deployment(name: &str) -> admin::DeleteDeploymentRequest { admin::DeleteDeploymentRequest { deployment: name.into() } }

const LEDGER: [u8; 16] = [9; 16];

#[tokio::test]
async fn an_admin_create_then_delete_round_trips_the_deployment_under_its_requested_id() {
    let registers = registers();
    let (api, _) = local(&registers);
    let db = db_of(&LEDGER);
    let Ok(Done::Created(created)) = api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await else {
        panic!("expected the deployment created");
    };
    assert_eq!(created.database_id, Bytes::copy_from_slice(&LEDGER));
    assert_eq!(created.history_id, Bytes::copy_from_slice(&LEDGER));
    assert_eq!(created.scope, Some(proto::ServingScope::placed(
        proto::ScopeRef { database_id: Bytes::copy_from_slice(&LEDGER), writer_epoch: 2 }, "p", "c",
    )));
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(birth)) }) = &created.birth else {
        panic!("expected created birth evidence");
    };
    let (verified, genesis) = crate::protocol::seal_evidence::verify_created_birth(birth).unwrap();
    assert_eq!((*verified.database.as_bytes(), *verified.history.as_bytes(), verified.writer_epoch), (LEDGER, LEDGER, 2));
    assert_eq!((genesis.db.pool.as_str(), genesis.db.cell.as_str()), ("p", "c"));
    assert_eq!(registers.names().name(&pool("p"), "ledger").await.unwrap().unwrap().value.serving(), Some(db));
    assert_eq!(registers.shared().named_records().named(&Cell::new("c"), db).await.unwrap().unwrap().value.name, "ledger");

    let Ok(Done::Dropped(dropped)) = api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await else {
        panic!("expected the deployment dropped");
    };
    assert_eq!(dropped.database_id.as_ref(), LEDGER);
    assert_eq!(registers.names().name(&pool("p"), "ledger").await.unwrap().unwrap().value, NameRecord::Dropped { db });
}

#[tokio::test]
async fn a_retried_admin_create_answers_the_same_database_and_its_id_binds_no_other_name() {
    let registers = registers();
    let (api, local) = local(&registers);
    let request = create_deployment("ledger", Some(LEDGER));
    let first = api.create_deployment(&Caller::Control, &request).await;
    assert!(matches!(first, Ok(Done::Created(_))), "{first:?}");
    assert_eq!(api.create_deployment(&Caller::Pool(pool("p")), &request).await, first, "a retry from a node answers the record");
    assert_eq!(api.create_deployment(&Caller::Control, &create_deployment("other", Some(LEDGER))).await, Err(Reason::KeyConflict(Empty {})));
    assert!(registers.names().name(&pool("p"), "other").await.unwrap().is_none());

    let later = SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR) + 1;
    expire_retry_timers(&api, &local, &registers, later).await;
    assert_eq!(api.create_deployment(&Caller::Control, &request).await, first, "past its record, the name that binds the id answers");
}

#[tokio::test]
async fn an_admin_create_under_an_id_whose_database_ended_is_gone() {
    let registers = registers();
    let (api, local) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await.expect("delete");
    expire_retry_timers(&api, &local, &registers, SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR) + 1).await;
    assert_eq!(api.create_deployment(&Caller::Control, &create_deployment("ledger2", Some(LEDGER))).await, Err(crate::protocol::gone(GoneCause::Dropped)));
    assert!(registers.names().name(&pool("p"), "ledger2").await.unwrap().is_none());
}

#[tokio::test]
async fn an_admin_delete_answers_the_deadline_its_drop_recorded_on_every_retry() {
    let registers = registers();
    let (api, local) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    let Ok(Done::Dropped(dropped)) = api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await else {
        panic!("expected the deployment dropped");
    };
    let recorded = registers.shared().drops().dropped(&pool("p"), db_of(&LEDGER)).await.unwrap().expect("the drop's record");
    assert_eq!(dropped.unreadable_by_micros, recorded.unreadable_by_micros);
    assert_eq!(api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await, Ok(Done::Dropped(dropped.clone())));

    let proof = erasure_proof("ledger".into(), &dropped);
    assert_eq!(proof.unreadable_by_micros, dropped.unreadable_by_micros);
    assert_eq!(proto::Dropped::decode(proof.proof.as_slice()).unwrap(), dropped, "the proof is the recorded Dropped");

    expire_retry_timers(&api, &local, &registers, SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR) + 1).await;
    assert_eq!(api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await, Err(crate::protocol::gone(GoneCause::Dropped)));
}

#[tokio::test]
async fn an_admin_delete_of_another_pools_deployment_is_forbidden() {
    let registers = registers();
    let (api, _) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    assert_eq!(api.delete_deployment(&Caller::Pool(pool("q")), &delete_deployment("ledger")).await, Err(Reason::Forbidden(Empty {})));
    assert_eq!(registers.names().name(&pool("p"), "ledger").await.unwrap().unwrap().value.serving(), Some(db_of(&LEDGER)));
}

#[tokio::test]
async fn an_admin_create_of_a_live_id_whose_named_hint_is_gone_is_refused() {
    let registers = registers();
    let (api, local) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    registers.shared().named_records().forget_named(&Cell::new("c"), db_of(&LEDGER)).await.unwrap();
    expire_retry_timers(&api, &local, &registers, SystemClock.unix_millis() + rtdb_cell::lifecycle::millis(RETRY_FOR) + 1).await;
    assert_eq!(api.create_deployment(&Caller::Control, &create_deployment("other", Some(LEDGER))).await, Err(Reason::Forbidden(Empty {})));
    assert!(registers.names().name(&pool("p"), "other").await.unwrap().is_none(), "no second name binds the live database");
}

#[tokio::test]
async fn an_admin_create_of_a_disposed_id_is_gone() {
    let registers = registers();
    let (api, _, storage) = local_with_storage(&registers);
    let disposed = [5; 16];
    storage.disposed.lock().push(db_of(&disposed));
    assert_eq!(api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(disposed))).await, Err(crate::protocol::gone(GoneCause::Dropped)));
    assert!(registers.names().name(&pool("p"), "ledger").await.unwrap().is_none());
}

#[tokio::test]
async fn two_racing_claims_of_one_fresh_id_bear_exactly_one_database() {
    let registers = registers();
    let (api, local) = local(&registers);
    let (a, b) = tokio::join!(
        api.create_deployment(&Caller::Control, &create_deployment("alpha", Some(LEDGER))),
        api.create_deployment(&Caller::Control, &create_deployment("beta", Some(LEDGER))),
    );
    assert_eq!([&a, &b].iter().filter(|reply| matches!(reply, Ok(Done::Created(_)))).count(), 1, "{a:?} {b:?}");
    let bound = [registers.names().name(&pool("p"), "alpha").await.unwrap(), registers.names().name(&pool("p"), "beta").await.unwrap()];
    assert_eq!(bound.iter().filter(|name| name.as_ref().is_some_and(|name| name.value.serving() == Some(db_of(&LEDGER)))).count(), 1);

    let raced = db_of(&[6; 16]);
    let window = std::time::Duration::from_secs(24 * 3600);
    let (c, d) = tokio::join!(
        local.node.lifecycle.create_as("gamma", window, Some(rtdb_cell::lifecycle::Planned::Claimed(raced)), None),
        local.node.lifecycle.create_as("delta", window, Some(rtdb_cell::lifecycle::Planned::Claimed(raced)), None),
    );
    assert_eq!([c.is_ok(), d.is_ok()].iter().filter(|born| **born).count(), 1, "{c:?} {d:?}");
}

#[tokio::test]
async fn a_drop_by_id_from_another_pool_is_refused_even_when_the_hint_points_into_its_pool() {
    let registers = registers();
    let (api, _) = local(&registers);
    let cell = Cell::new("c");
    let ledger = db_of(&LEDGER);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    let mine = db_of(&[7; 16]);
    registers.routes().claim_route(&cell, "mine", &pool("q"), Tier::Standard).await.unwrap();
    registers.names().put_name(&pool("q"), "mine", None, &NameRecord::bound(mine)).await.unwrap();
    let observed = registers.shared().named_records().named(&cell, ledger).await.unwrap().unwrap();
    registers.shared().named_records().replace_named(&cell, ledger, &observed.tag, &NamedRecord::new("mine")).await.unwrap();

    let refused = api.bind_for(Caller::Pool(pool("q")), "mallory").drop_database(drop_request(ledger, 1)).await;
    assert!(matches!(refused, Err(Reason::Gone(_))), "{refused:?}");
    assert_eq!(registers.names().name(&pool("p"), "ledger").await.unwrap().unwrap().value.serving(), Some(ledger));
}

#[tokio::test]
async fn an_admin_drops_proof_deadline_is_the_one_its_drop_act_recorded() {
    let registers = registers();
    let (api, _) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    let Ok(Done::Dropped(dropped)) = api.delete_deployment(&Caller::Control, &delete_deployment("ledger")).await else {
        panic!("expected the deployment dropped");
    };
    let recorded = registers.shared().drops().dropped(&pool("p"), db_of(&LEDGER)).await.unwrap().expect("the drop's record");
    let proof = erasure_proof("ledger".into(), &dropped);
    assert_eq!(proof.unreadable_by_micros, recorded.unreadable_by_micros);
    assert_eq!(proto::Dropped::decode(proof.proof.as_slice()).unwrap().unreadable_by_micros, recorded.unreadable_by_micros);
}

#[tokio::test]
async fn an_operators_drop_records_the_deadline_its_disposal_pages_against() {
    let registers = registers();
    let (api, local) = local(&registers);
    let orders = db_of(&api.bind("alice").create(create("orders", 1)).await.expect("create").database_id);
    assert_eq!(drop_named(&registers, local.as_ref(), &pool("p"), "orders").await.expect("drop"),
        rtdb_cell::decide::Outcome::Done);
    let recorded = registers.shared().drops().dropped(&pool("p"), orders).await.unwrap().expect("an operator's drop records its deadline");
    local.node.lifecycle.end(orders).await.expect("a second drop of the ended database");
    assert_eq!(registers.shared().drops().dropped(&pool("p"), orders).await.unwrap(), Some(recorded), "the first drop's deadline stands");
}

#[tokio::test]
async fn a_quarantined_drop_does_not_issue_an_erasure_receipt() {
    use rtdb_store::directory::registers::quarantine::{QuarantineRecord, QuarantineStatus};

    let registers = registers();
    let (api, local) = local(&registers);
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.unwrap();
    let db = db_of(&LEDGER);
    local.node.lifecycle.wake(db, false).await.unwrap();
    let current = local.node.db(db).head().await.unwrap();
    let record = QuarantineRecord {
        genesis: current.value.segment().unwrap().genesis.bytes(), held: None, sent: Vec::new(),
        status: QuarantineStatus::Pending,
    };
    registers.shared().quarantines().record(local.node.lifecycle.cell(), db, &record).await.unwrap();

    let request = delete_deployment("ledger");
    let refusal = Err(Reason::WriterQuarantined(Empty {}));
    assert_eq!(api.delete_deployment(&Caller::Control, &request).await, refusal);
    local.node.lifecycle.drop_quarantined("ledger", db).await.unwrap();
    assert_eq!(api.delete_deployment(&Caller::Control, &request).await, refusal);
}

#[tokio::test]
async fn a_collected_drop_record_stays_gone_when_the_ended_database_is_dropped_again() {
    let registers = registers();
    let (api, local) = local(&registers);
    let db = db_of(&LEDGER);
    let pool = pool("p");
    let request = delete_deployment("ledger");
    api.create_deployment(&Caller::Control, &create_deployment("ledger", Some(LEDGER))).await.expect("create");
    let original = api.delete_deployment(&Caller::Control, &request).await.expect("delete");
    let id = registers.shared().drops().dropped(&pool, db).await.unwrap().unwrap().origin.retry.unwrap();
    let mut record = registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().unwrap().value;
    registers.shared().drops().forget_drop(&pool, db).await.unwrap();

    assert_eq!(api.delete_deployment(&Caller::Control, &request).await, Ok(original));
    expire_retry_timers(&api, &local, &registers, record.expires_at).await;
    record.outcome = None;
    registers.retries().put_retry(api.cell.retry_pool(), &id, None, &record).await.unwrap();
    assert_eq!(api.delete_deployment(&Caller::Control, &request).await, Err(crate::protocol::gone(GoneCause::Dropped)));
    local.node.lifecycle.end(db).await.unwrap();
    local.node.lifecycle.end_unbound(db, None).await.unwrap();
    assert_eq!(registers.shared().drops().dropped(&pool, db).await.unwrap(), None);
}

#[tokio::test]
async fn a_timers_end_of_an_unbound_database_records_the_deadline_its_disposal_pages_against() {
    let registers = registers();
    let (api, local) = local(&registers);
    let request = proto::CreateRequest { source: Some(spec(UNREGISTERED_SOURCE_KIND)), ..create("orders", 1) };
    api.bind("alice").create(request).await.expect_err("a refused source leaves an unbound head");
    let id = RetryId::new("alice", &retry_key(1));
    let unbound = registers.retries().retry(api.cell.retry_pool(), &id).await.unwrap().unwrap().value.planned.expect("the planned head");
    local.node.lifecycle.end_unbound(unbound, Some("orders")).await.expect("the unbound timer ends it");
    assert!(registers.shared().drops().dropped(&pool("p"), unbound).await.unwrap().is_some(), "a timer's drop records its deadline");
}

#[tokio::test]
async fn a_fork_at_an_undone_parent_cut_is_refused_and_at_cap_stays_allowed() {
    let registers = registers();
    let (api, local) = local(&registers);
    let backend = api.bind("alice");
    let created = backend.create(create("orders", 1)).await.unwrap();
    let parent = db_of(&created.database_id);

    // Append two committed frames (pos 1 and pos 2) and capture their exact seals before restoring.
    local.node.lifecycle.wake(parent, false).await.unwrap();
    let before = head(&local.node.log, parent).await;
    let segment = before.value.segment().unwrap();
    let base = local.node.db(parent).segments.query(&segment).await.unwrap().commit.0;
    let cap_pos = base + 1;
    let undone_pos = base + 2;
    local.node.writer_of(parent).append(logkeeper_contract::Lsn(cap_pos), vec![logkeeper_contract::Record::plain(Bytes::from_static(b"kept"), [0; 32])]).await.unwrap();
    local.node.writer_of(parent).append(logkeeper_contract::Lsn(undone_pos), vec![logkeeper_contract::Record::plain(Bytes::from_static(b"undone"), [0; 32])]).await.unwrap();
    let cap_seal = local.node.lifecycle.cut_seal("orders", cap_pos).await.unwrap().expect("seal at cap");
    let undone_seal = local.node.lifecycle.cut_seal("orders", undone_pos).await.unwrap().expect("seal at undone");

    // Restore in place back to cap_pos; marker lies strictly above undone_pos.
    let restored = backend.restore(scoped_restore(parent, before.version.0, cap_pos, 2)).await.unwrap();
    let marker_pos = restored.marker_evidence.as_ref().unwrap().cut.as_ref().unwrap().position;
    assert!(cap_pos < undone_pos && undone_pos < marker_pos);

    async fn fork_at(node: &Node, parent: Db, position: u64, seal: &rtdb_log::writer_seal::WriterSeal, key: u8) -> proto::ForkRequest {
        proto::ForkRequest {
            parent_cut: Some(proto::Cut {
                database_id: super::wire(parent),
                position,
                time_micros: cut_time_at(position),
            }),
            parent_seal: Some(crate::protocol::seal_evidence::seal_evidence(
                &seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact,
            )),
            child_database_id: Bytes::from(vec![key + 120; 16]),
            retry_key: fork_retry_key(node, key).await,
            mode: proto::LifecycleMode::Order.into(),
            key_ranges: Vec::new(),
            feed_key: Bytes::new(),
        }
    }

    // Fork at the undone parent_cut is refused with Reason::Undone naming (marker, cap).
    let refused = backend.fork(fork_at(&local.node, parent, undone_pos, &undone_seal, 3).await).await.unwrap_err();
    assert_eq!(refused, Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: super::wire(parent), position: marker_pos, time_micros: cut_time_at(cap_pos) }),
        cap: Some(proto::Cut { database_id: super::wire(parent), position: cap_pos, time_micros: cut_time_at(cap_pos) }),
    }));

    // Fork at cap_pos (at or below the cap) still succeeds.
    backend.fork(fork_at(&local.node, parent, cap_pos, &cap_seal, 4).await).await.expect("fork at cap stays readable");

    // Second nested restore to genesis (0) makes cap_pos undone too.
    let after_first = head(&local.node.log, parent).await;
    let second = backend.restore(scoped_restore(parent, after_first.version.0, 0, 5)).await.unwrap();
    let marker2 = second.marker_evidence.as_ref().unwrap().cut.as_ref().unwrap().position;
    assert!(marker2 > marker_pos);
    let refused_nested = backend.fork(fork_at(&local.node, parent, cap_pos, &cap_seal, 6).await).await.unwrap_err();
    assert_eq!(refused_nested, Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: super::wire(parent), position: marker2, time_micros: None }),
        cap: Some(proto::Cut { database_id: super::wire(parent), position: 0, time_micros: None }),
    }));
}
