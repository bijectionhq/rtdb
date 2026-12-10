//! A node whose databases are Multi writers placed on one in-memory test cell, and the hooks a test drives them with.

#![allow(dead_code)]

use rtdb_cell::seat::Seat;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex, atomic::{AtomicBool, AtomicI64, Ordering}},
    time::Duration,
};

use async_trait::async_trait;
use rtdb_maintenance::jobs::{JobDispatcher, WorkerDirectory};
use rtdb_unit_store::crypt::StorageDomain;
use rtdb_value::names::NodeId;
use rtdb_fold_persisted::HeadState;

use rtdb_fold_persisted::derived::DerivedBuilder;
use rtdb_fold_persisted::catalog::TrieCatalog;
use rtdb_fold_persisted::catalog::Decision;
use rtdb_maintenance::jobs::{JobReply, JobRequest};
use rtdb_host::node_assembly::default_side_indexes;
use rtdb_session::node_runtime::{Database, Node, NodeOptions, NodeServices};
use rtdb_database::attached::PlacementAt;
use rtdb_session::serving::Attachment;
use rtdb_effects::{WallClock, WallTime};
#[path = "../fixtures/mod.rs"]
mod fixtures;

use fixtures::placed_cell::PlacedCell;
use rtdb_tx::transact::{Cell, Effects, Receipt, Row, RowEffect, GuardedWrite, ValidTime, Window};
use rtdb_value::{id::{EntityId, TableRef}, error::Result, ordered::StructFields, timestamp::Timestamp, value::Value};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// A configured local `xtdb` principal with default read-write policy for node integration tests.
pub fn principal() -> Arc<rtdb_auth::Principal> {
    rtdb_auth::Principal::configured(
        rtdb_auth::AccountIdentity::Local(rtdb_auth::UserName::new("xtdb").unwrap()),
        rtdb_auth::AccessPolicy::from_config(None),
        &rtdb_budget::memory::MemoryBudget::new(1 << 20),
    )
    .unwrap()
}

/// A clock that moves on a millisecond at every reading unless held, and by whole durations when a test moves it.
pub struct TestClock {
    micros: AtomicI64,
    held: AtomicBool,
}

impl TestClock {
    pub fn starting_at(micros: i64) -> Arc<Self> {
        Arc::new(Self { micros: AtomicI64::new(micros), held: AtomicBool::new(false) })
    }

    pub fn advance(&self, by: Duration) {
        self.micros.fetch_add(i64::try_from(by.as_micros()).unwrap(), Ordering::Relaxed);
    }

    /// Sets the clock to `micros`, backwards too, as a test stepping its clock does.
    pub fn set(&self, micros: i64) {
        self.micros.store(micros, Ordering::Relaxed);
    }

    /// Stops the clock moving on at each reading, or lets it move again.
    pub fn hold(&self, held: bool) {
        self.held.store(held, Ordering::Relaxed);
    }

    fn peek(&self) -> Timestamp {
        Timestamp(self.micros.load(Ordering::Relaxed))
    }
}

impl WallClock for TestClock {
    fn now(&self) -> WallTime {
        let step = if self.held.load(Ordering::Relaxed) { 0 } else { 1000 };
        WallTime::from_micros(self.micros.fetch_add(step, Ordering::Relaxed))
    }
}

/// A domain without workers: its jobs build in the writer's own process.
struct InProcess;

#[async_trait]
impl WorkerDirectory for InProcess {
    async fn workers(&self, _: &StorageDomain) -> Result<Vec<(NodeId, SocketAddr)>> {
        Ok(Vec::new())
    }
}

struct Attached {
    db_id: Uuid,
    serving: Arc<Attachment>,
    seat: Arc<Seat>,
}

pub struct Placed {
    pub node: Node,
    pub cell: PlacedCell,
    pub clock: Arc<TestClock>,
    driver: JoinHandle<Result<()>>,
    jobs: JobDispatcher,
    attached: Mutex<BTreeMap<String, Attached>>,
    /// The next head version a placement is installed at, so every attachment is a placement afresh.
    epochs: AtomicI64,
    /// The retry key of the next `transact`.
    keys: AtomicI64,
}

impl Placed {
    /// The node defaults.
    pub fn options() -> NodeOptions { NodeOptions::default() }

    /// Services over `clock`, which the cell's writers stamp their transactions with too.
    pub fn services(clock: Arc<TestClock>, local: NodeServices) -> NodeServices {
        NodeServices { clock, ..local }
    }

    /// A placed node with `xtdb` attached, under `local`'s identities, observers and catalog providers.
    pub async fn start(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::start_with(Self::options(), Self::services(clock.clone(), local), clock).await
    }

    /// A placed node opened with `options` and `services`, whose clock must be `clock`, with `xtdb` attached.
    pub async fn start_with(options: NodeOptions, services: NodeServices, clock: Arc<TestClock>) -> Self {
        Self::start_building(options, services, clock, default_builders()).await
    }

    /// [`Self::start_with`], whose cell's writers build the plug-in `builders`: pass the builder ports of the plug-ins the
    /// node's services read with, so the writer publishes what the node's queries read.
    pub async fn start_building(
        options: NodeOptions, services: NodeServices, clock: Arc<TestClock>, builders: Vec<Arc<dyn DerivedBuilder>>,
    ) -> Self {
        let placed = Self::open(&options, services, clock, builders).await;
        placed.attach("xtdb").await;
        placed
    }

    /// A placed node with nothing attached.
    pub async fn empty(local: NodeServices) -> Self {
        let clock = TestClock::starting_at(1_000_000);
        Self::open(&Self::options(), Self::services(clock.clone(), local), clock, default_builders()).await
    }

    async fn open(options: &NodeOptions, services: NodeServices, clock: Arc<TestClock>, builders: Vec<Arc<dyn DerivedBuilder>>) -> Self {
        let (node, driver) = rtdb_host::node_assembly::open(options.clone(), services).await.unwrap();
        let cell = PlacedCell::building(
            Arc::new({
                let clock = clock.clone();
                move || Timestamp(clock.now().as_micros())
            }),
            builders,
        );
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let jobs = JobDispatcher::new(Arc::clone(cell.jobs()), Arc::new(InProcess), Arc::new(tls));
        Self {
            node, cell, clock, jobs, driver: tokio::spawn(driver.run()),
            attached: Mutex::default(), epochs: AtomicI64::new(1), keys: AtomicI64::new(1),
        }
    }

    /// Attaches `name`, creating it in the cell on its first attachment and failing its writer over on a later one.
    pub async fn attach(&self, name: &str) -> Arc<Database> {
        let existing = self.attached.lock().unwrap().get(name).map(|attached| attached.db_id);
        let db_id = match existing {
            Some(db_id) => db_id,
            None => {
                let db_id = Uuid::new_v4();
                self.cell.create(db_id).await;
                db_id
            }
        };
        let epoch = self.epochs.fetch_add(1, Ordering::Relaxed);
        let writer_node = if epoch % 2 == 1 { 1 } else { 2 };
        let seat = Arc::new(Seat::new(self.cell.writer(db_id, writer_node).await));
        let serving = Arc::new(Attachment::new(Arc::clone(seat.handle()), Arc::clone(&self.cell.memory)));
        let permit = self.node.try_reserve_placed_open().unwrap().expect("a placed open slot is free");
        let placement = PlacementAt { database: db_id, version: u64::try_from(epoch).unwrap(), segment: 0 };
        let database = self.node.attach_multi(name.into(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.attached.lock().unwrap().insert(name.into(), Attached { db_id, serving, seat });
        database
    }

    /// Detaches `name`, shuts its writer down and attaches it again under a writer that fails over from it, which opens
    /// from what the cell holds durably: a restart of `name`.
    pub async fn restart(&self, name: &str) -> Arc<Database> {
        self.node.detach_local(name.into()).await.unwrap();
        self.seat(name).shutdown().await.unwrap();
        self.attach(name).await
    }

    /// Splits `places` of `name` off home to shard 1 (SHARD-v1 §0), so `name` runs two shards from here on: detaches
    /// it, shuts its writer down, and attaches it again under a writer that fails over from it, starts the shard
    /// runtime and splits. A session opened before reads the replaced database no longer.
    pub async fn split(&self, name: &str, places: Vec<rtdb_format::log_record::shard::PlaceRange>) -> Arc<Database> {
        self.split_into(name, vec![places]).await
    }

    /// [`Self::split`] into `splits.len() + 1` shards: home gives the places `splits[k]` names to shard `k + 1`, in turn.
    pub async fn split_into(&self, name: &str, splits: Vec<Vec<rtdb_format::log_record::shard::PlaceRange>>) -> Arc<Database> {
        use rtdb_format::log_record::shard::ShardId;
        self.node.detach_local(name.into()).await.unwrap();
        self.seat(name).shutdown().await.unwrap();
        let db_id = self.database_id(name);
        let epoch = self.epochs.fetch_add(1, Ordering::Relaxed);
        let writer_node = if epoch % 2 == 1 { 1 } else { 2 };
        let shards = u32::try_from(splits.len() + 1).unwrap();
        let writer = self.cell.writer(db_id, writer_node).await;
        writer.start_shards_with(std::num::NonZeroU32::new(shards).unwrap()).await.unwrap();
        for (receiver, places) in (1..).map(ShardId).zip(splits) {
            writer.split_shard(ShardId::HOME, receiver, places).await.unwrap();
        }
        let seat = Arc::new(Seat::new(writer));
        let serving = Arc::new(Attachment::new(Arc::clone(seat.handle()), Arc::clone(&self.cell.memory)));
        let permit = self.node.try_reserve_placed_open().unwrap().expect("a placed open slot is free");
        let placement = PlacementAt { database: db_id, version: u64::try_from(epoch).unwrap(), segment: 0 };
        let database = self.node.attach_multi(name.into(), Arc::clone(&serving), placement, permit).await.unwrap();
        self.attached.lock().unwrap().insert(name.into(), Attached { db_id, serving, seat });
        database
    }

    /// Commits `effects` to `name` as one guarded write through its writer, under a retry key of its own: their
    /// declarations, then their rows.
    pub async fn transact(&self, name: &str, effects: impl IntoIterator<Item = impl Into<Effects>>) -> Receipt {
        let key = self.keys.fetch_add(1, Ordering::Relaxed).to_be_bytes().repeat(2);
        let request = GuardedWrite {
            key, require: Vec::new(), window: Window { not_before: None, before: None, not_after: None }, guards: Vec::new(),
            then: effects.into_iter().map(Into::into).collect(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, anchor: Default::default(),
        };
        self.serving(name).write().transact(request.into(), &CancellationToken::new()).await.unwrap().into_kernel_receipt()
    }

    /// Puts `documents`, each naming its `_id`, into `public.<table>` of `name`, valid from the transaction on.
    pub async fn put(&self, name: &str, table: &str, documents: Vec<StructFields<Value>>) -> Receipt {
        self.put_valid(name, table, documents, None).await
    }

    /// [`Self::put`], valid over `valid` when it is given.
    pub async fn put_valid(&self, name: &str, table: &str, documents: Vec<StructFields<Value>>, valid: Option<ValidTime>) -> Receipt {
        let rows = documents.into_iter().map(|document| row(document, valid)).collect();
        self.transact(name, vec![RowEffect::Put { table: TableRef::new("public", table), rows, if_absent: false }]).await
    }

    /// Deletes `ids` from `public.<table>` of `name`, from the transaction on or over `valid`.
    pub async fn delete(&self, name: &str, table: &str, ids: Vec<EntityId>, valid: Option<ValidTime>) -> Receipt {
        self.transact(name, vec![RowEffect::Delete { table: TableRef::new("public", table), ids, valid }]).await
    }

    /// The writer serving `name`.
    pub fn serving(&self, name: &str) -> Arc<Attachment> {
        Arc::clone(&self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).serving)
    }

    pub fn seat(&self, name: &str) -> Arc<Seat> {
        Arc::clone(&self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).seat)
    }

    pub fn database_id(&self, name: &str) -> Uuid {
        self.attached.lock().unwrap().get(name).unwrap_or_else(|| panic!("{name} is not attached")).db_id
    }

    /// Flushes every row of `name`'s head into a published root, which also names every definition since the last one.
    pub async fn flush(&self, name: &str) {
        self.seat(name).maintenance().retained_root(None).await.unwrap();
    }

    /// Builds, in this process, every compaction and artefact `name`'s newest root offers, pass after pass until a pass
    /// applies nothing.
    pub async fn compact_all(&self, name: &str) {
        let (seat, db_id) = (self.seat(name), self.database_id(name));
        let cancellation = CancellationToken::new();
        loop {
            let Some(root) = seat.maintenance().job_root().await else { return };
            let mut requests = self.cell.jobs().compaction_requests(db_id, root).await.unwrap();
            requests.extend(self.cell.jobs().artefact_requests(db_id, root, &cancellation).await.unwrap());
            let mut applied = false;
            for request in requests {
                if let Some(reply @ JobReply::Built(_)) = self.jobs.dispatch(request.clone()).await.unwrap() {
                    applied |= seat.maintenance().accept_job(request, reply).await.unwrap() == Some(Decision::Applied);
                }
            }
            if !applied {
                return;
            }
        }
    }

    pub async fn apply_job(&self, name: &str, request: JobRequest) -> Option<Decision> {
        let reply = self.jobs.dispatch(request.clone()).await.unwrap()?;
        let seat = self.seat(name);
        seat.maintenance().accept_job(request, reply).await.unwrap()
    }

    /// `name`'s applied head, as its writer last folded it.
    pub async fn head(&self, name: &str) -> HeadState {
        self.seat(name).maintenance().applied_head().await.unwrap()
    }

    /// The tries of `name`'s applied head whose leaves are resident.
    pub async fn trie_catalog(&self, name: &str) -> Arc<TrieCatalog> {
        Arc::clone(self.head(name).await.snapshot().trie_catalog_ref())
    }

    pub async fn stop(self) {
        let writers: Vec<_> = self.attached.lock().unwrap().values().map(|attached| Arc::clone(&attached.seat)).collect();
        for seat in writers {
            seat.shutdown().await.unwrap();
        }
        self.node.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.driver).await.unwrap().unwrap().unwrap();
    }
}

/// A row of `document`, keyed by its `_id`.
pub fn row(mut document: StructFields<Value>, valid: Option<ValidTime>) -> Row {
    let id = match document.remove("_id").expect("a document names its _id") {
        Value::I64(id) => EntityId::Integer(id),
        Value::I32(id) => EntityId::Integer(i64::from(id)),
        Value::Utf8(id) => EntityId::String(id.to_string()),
        Value::Binary(id) => EntityId::Binary(id.to_vec()),
        other => panic!("unsupported _id {other:?}"),
    };
    let cells = document.into_iter().map(|(column, value)| (column, Cell::Value(value))).collect();
    Row { id, valid, cells }
}

/// The builder ports of the plug-ins a node assembles by default.
pub fn default_builders() -> Vec<Arc<dyn DerivedBuilder>> {
    default_side_indexes().unwrap().builders().collect()
}
