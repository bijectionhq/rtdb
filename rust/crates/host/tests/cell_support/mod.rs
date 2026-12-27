//! RTDB Multi on Logkeeper, end to end in one process.
//!
//! A [`Cell`] is everything a cell's nodes share:
//! - Logkeeper's in-process keepers (real segment state machines behind a `KeeperPort`), six of them over three zones;
//! - the head registers and the directory registers (`route/`, `name/`, `member/`, `masking-mark/`, `due/`), in memory;
//! - the storage domain's objects, in one in-memory object store standing in for S3;
//! - the domain's key media (the key service, the key home and a local KMS key) as key files in a temporary directory.
//!
//! A [`Node`] is one `rtdb node` process as `rtdb_host::process::start_node` assembles it, minus the peer
//! listener and ingress: the serving engine with its pgwire listener, the agent over the cell's log tier, and its own
//! storage domain opened over the cell's shared media. Tests reach databases through the agent's lifecycle (the
//! control process's acts), write through the serving driver `rtdb.v1.Transact` calls (SQL DML is refused on a multi
//! database), and read through pgwire on the node that writes them.

use rtdb_unit_store::unit_store::UnitStore;
const CELL_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/cell", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
const CHECKPOINT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/checkpoint", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const CREATE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/create", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const FORK: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/fork", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const HEAD: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/head", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const HEAD_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/head", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));
const KEEPER: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/keeper", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const KEY_HOME: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/key-home", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const LOG_TIER: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/log-tier", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const LOG_TIER_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/log-tier", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const MOVE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/move", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const NOT_ACCEPTED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/not-accepted", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const NOT_LOCAL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/not-local", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const NO_ROOT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/no-root", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const OUTCOME: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/outcome", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const PGWIRE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/pgwire", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const PGWIRE_CONNECT_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/pgwire-connect", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const POOL_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/pool", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
const RESTORE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/restore", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const ROW: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/row", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const SQL_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/sql", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const STORED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/stored", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const WITNESS: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/witness", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const WITNESS_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/witness", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));

mod visible_rows;

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use rtdb_budget::memory::MemoryBudget;
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, WriterHandle};
use rtdb_erasure::ByReachability;
use rtdb_store::register::{Db, Pool};
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_history::attachment::due::{DuePurpose, DueSet, ReportPosition};
use rtdb_cell::maintenance::due_runner::FireOutcome;
use rtdb_identity::local::LocalAuthority;
use rtdb_identity::{Certified, IdentityPort, NodeIdentity, NodeKey, PoolAddress, Standing, NodeSubject};
use logkeeper::{Condition, KeeperPort, LogConfig, RegisterError, Objects, Tag};
use logkeeper_testkit::MemoryKeepers;
use rtdb_log::keeper::LogTier;
use logkeeper_contract::HeadRecord;
use logkeeper_contract::{Key32, ListedSegmentKey, LogRef, SegmentKeyError, SegmentKeys};
use logkeeper_contract::SegmentKey as ContractSegmentKey;
use logkeeper_contract::{BoxFuture, Checkpoint, ClusterId, Head, HeadVersion, KeeperId, Lsn, NodeId as KeeperNodeId, Record, SegmentId, SegmentRef, TimeWitness};
use logkeeper_contract::{KeyDigest, ReadResult, WriteResult};
use rtdb_domain::placement::{PoolId, Scope};
use rtdb_log::{CellLimits, PoolLog, log_address};
use rtdb_cell::agent::admission::AdmissionOptions;
use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, residency::{InUse, WakeKind}};
use rtdb_cell::PoolLogs;
use rtdb_cell::lifecycle::LifecycleLogs;
use rtdb_cell::decide::LossEvidence;
use rtdb_cell_membership::outcome::Outcome;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell::lifecycle::acts::{LifecycleActs, PreparedFork, RestoreOrder};
use rtdb_cell::lifecycle::desk::{ActDispatcher, CallerScope, DropScope, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleRequest};
use rtdb_cell::lifecycle::seats::Seats;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_records::records::ControlFamily;
use rtdb_cell_registers::records::{
    DropRecord, DueReportRecord, LifecycleOutcome, RestoreBasis, RestoreReceipt, RestoreStatement,
    ScopeRef, ServingScope,
};
use rtdb_cell_registers::standing::{ReceiptKey, SuspensionId};
use rtdb_cell::databases::catalog_name;
use rtdb_cell::peer::{self, Verdict, node::NodeHandler, pool_dues::{AskedWindows, PeerPoolDues}};
use rtdb_value::coord::{DatabaseId, TerminalCut};
use rtdb_cell::databases::WriterDatabases;
use rtdb_host::assemble::assemble;
use rtdb_host::config::NodeConfiguration;
use rtdb_host::handle::HostHandle;
use rtdb_host::providers::{Certification, ControlProviders, Providers};
use rtdb_host::spec::{ControlSections, ProcessSpec, Role};
use rtdb_net::Network as _;
use rtdb_host::{HostedOptions, ServerDriver, ServerHandle};
use rtdb_keys::keyrings::UnitKeyrings;
use rtdb_schema_vocab::index_declaration::KindId;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Declaration, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_adapter_feeds::feeds::AdapterReadEvidence;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS;
use logkeeper::PortError;
use logkeeper_contract::Clock as _;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

// M4 plan: harness hooks the planned scenarios in `tests/scenarios.rs` need.
// Built:
// - Head with version: `Node::head_version(db)`, `log.head(db)` through the node's Logkeeper log handle.
// - Key home: `Cell::segment_key(pool, db, segment)`, K_S read through keyhome's `SegmentKeys` client (absent, present
//   with the key, or retired by a tombstone), and `Cell::segment_keys()` listing every `keys/e2e/log/<log>/seg/` object.
// - Keeper bytes: `Cell::stored(pool, keeper, segment)`, the records one keeper holds, read raw at that keeper.
// - Segment bounds: `NodeOptions::segment_lifetime` (D_SEG) and `NodeOptions::max_segment_records` (the per-K_S
//   encryption bound), Logkeeper's `LogConfig` fields.
// - Segment key retirement: `Node::drop_segment(cell, segment, coverage)`, the §0 drop under a covering checkpoint.
// - Pools: `Cell::start_node_in(pool)`, `Cell::move_to(db, name, to)`, `Node::handoff(db, to)`; a redirect is what
//   `Node::wake` answers on the old node.
// - Identity: `Cell::certificate(pool, key)` issues a node certificate for another pool over a given key, and
//   `Cell::raw_keeper(certified)` sends keeper requests as that certificate's {cell, pool, key}.
// - Admission: `NodeOptions::admission` sets the budgets and paces; `Residency::admission().observed()` is the probe.
// - Witnessed time: `Cell::advance_witness(by)` moves every keeper's clock, `Cell::witness(pool)` asks the keepers
//   (`LogApi::witness`), and `Node::pin_expiry()` fires the pool's PinExpiry timers once.
// Stubbed (`todo!()`):
// - `Node::checkpoint`: no forced flush is reachable without a db accessor (the writer seam has none).

pub const CELL: &str = "cell";
pub const POOL: &str = "pool";
/// The cell's second pool, for moves and scope checks.
pub const OTHER_POOL: &str = "q";
pub const DOMAIN: &str = "e2e";

/// Logkeeper's keeper requests and replies, for [`RawKeeper`].
pub use logkeeper_proto::{SegRefusal, SegReply, SegRequest};

/// How a node is started, beyond what every node of the cell shares.
#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// The pool the node's certificate names, and so the pool it serves.
    pub pool: String,
    /// The node's admission budgets and paces.
    pub admission: AdmissionOptions,
    /// D_SEG: how long the node's writer keeps one segment, and so one K_S, before it rolls (`LogConfig`).
    pub segment_lifetime: Option<Duration>,
    /// The most records the node's writer seals under one K_S before it rolls (`LogConfig`; 2^30 by default).
    pub max_segment_records: Option<u64>,
    /// The writer tick's step (`AgentOptions::reseal_every`); 250 ms by default.
    pub writer_tick: Option<Duration>,
    /// The least time between a writer's job passes (`AgentOptions::job_every`); 30 s by default.
    pub job_every: Option<Duration>,
    /// Keepers on which the node places no segment. It still reads and fences the segments they hold.
    pub avoided: Vec<KeeperId>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { pool: POOL.into(), admission: AdmissionOptions::default(), segment_lifetime: None, max_segment_records: None, writer_tick: None, job_every: None, avoided: Vec::new() }
    }
}

/// The code of a session the node refused to open, as one does while a roll reopens the database on a fresh
/// writer.
pub const PGWIRE_CONNECT: &str = "rtdb.e2e/pgwire-connect";
const PGWIRE_PASSWORD: &str = "cell-test-password";
const PGWIRE_TLS_NAME: &str = "localhost";

/// What the key home holds for a segment's key, K_S.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentKey {
    Absent,
    /// The key, opened under the key-encryption key of its pool's owner group.
    Present(keyhome::Key32),
    /// Deleted: a tombstone retired the path.
    Retired,
}

/// The keepers' writer silence `q`.
pub const Q: Duration = Duration::from_millis(1000);

/// How long a node's member record outlives its last renewal: a killed node stops counting as alive after this.
pub const MEMBER_TTL: Duration = Duration::from_secs(2);

const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

const ALLOCATION_LIMIT: usize = 512 << 20;

/// Only the stopped keeper's zone can answer the first successor genesis.
/// The other zones still have their alternate members for the retry.
struct ShortGenesis {
    predecessor: SegmentId,
    zone: logkeeper_contract::Zone,
    attempt: Arc<OnceLock<SegmentId>>,
}

impl ShortGenesis {
    fn omit(&self, keeper: KeeperId, genesis: &logkeeper_contract::SegmentGenesis) -> bool {
        if !matches!(&genesis.predecessor, logkeeper_contract::Predecessor::Segment { id, .. } if *id == self.predecessor) {
            return false;
        }
        let segment = genesis.id();
        *self.attempt.get_or_init(|| segment) == segment
            && genesis.members.iter().any(|member| member.keeper == keeper && member.zone != self.zone)
    }
}

/// Inject faults at the keeper port without changing placement, key creation or head installation.
struct KeeperFaultLink {
    port: Arc<dyn KeeperPort>,
    omit: Arc<std::sync::Mutex<Option<(KeeperId, SegmentId)>>>,
    short: Arc<OnceLock<ShortGenesis>>,
    returns: Arc<std::sync::Mutex<Option<(SegmentId, KeeperId)>>>,
    keepers: MemoryKeepers,
}

impl KeeperPort for KeeperFaultLink {
    fn key(&self) -> KeyDigest { self.port.key() }
    fn node(&self) -> KeeperNodeId { self.port.node() }

    fn sign(&self, kind: logkeeper_contract::SignKind, bytes: &[u8]) -> std::io::Result<logkeeper_contract::IdentitySignature> {
        self.port.sign(kind, bytes)
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, logkeeper::PortError>> {
        if let SegRequest::Genesis { genesis } = &request
            && self.short.get().is_some_and(|fault| fault.omit(keeper, genesis))
        {
            return Box::pin(async { Err(logkeeper::PortError::Unreachable) });
        }
        if let SegRequest::Drop { segment } | SegRequest::Absence { segment } = &request
            && *self.omit.lock().unwrap() == Some((keeper, *segment))
        {
            return Box::pin(async { Err(logkeeper::PortError::Unreachable) });
        }
        if let SegRequest::Fence { segment, .. } = &request
            && let Some((_, back)) = self.returns.lock().unwrap().take_if(|(fenced, _)| *fenced == *segment)
        {
            self.keepers.restart(back);
        }
        self.port.call(keeper, request)
    }
}

/// What a cell's nodes share. Passive: nodes act on it, it acts on nothing.
pub struct Cell {
    keepers: MemoryKeepers,
    omit_drop: Arc<std::sync::Mutex<Option<(KeeperId, SegmentId)>>>,
    short_genesis: Arc<OnceLock<ShortGenesis>>,
    returns_at_fence: Arc<std::sync::Mutex<Option<(SegmentId, KeeperId)>>>,
    registers: DueStore,
    register_store: rtdb_store::register::RegisterStore,
    heads: Arc<keyhome::MemoryKeyBucket>,
    control: tokio::sync::OnceCell<TestControl>,
    authority: Arc<LocalAuthority>,
    /// The storage domain's provider leaf: the S3 bucket every node of the pool opens.
    objects: Arc<rtdb_blob::memory::MemoryBlobStore>,
    /// The domain's key media as `domainStorage.keyService.files` lays them out: the key service's two media, the key
    /// home's two key buckets and its local KMS key, and the native node's lineage store.
    key_files: tempdir::Dir,
    /// How far every keeper's clock has been moved ahead ([`Cell::advance_witness`]), µs.
    witness_ahead: std::sync::Mutex<i64>,
    /// Every head register CAS any node of the cell made.
    head_cases: Arc<std::sync::Mutex<HeadCases>>,
    /// Every `K_S` any node of the cell asked the key home to create, with the data key it wraps.
    created_keys: Arc<std::sync::Mutex<Vec<SegmentKeyCreation>>>,
    /// Every 32-byte draw of any node's log tier, which [`Cell::writer_key`] finds a segment's writer key among.
    draws: Arc<RecordedDraws>,
}

/// The system's entropy, keeping every 32-byte draw.
#[derive(Default)]
struct RecordedDraws(std::sync::Mutex<Vec<[u8; 32]>>);

impl logkeeper_effects::Entropy for RecordedDraws {
    fn fill_bytes(&self, dest: &mut [u8]) -> std::result::Result<(), logkeeper_effects::EntropyFailed> {
        rtdb_effects::system::effects().entropy().fill_bytes(dest)?;
        if let Ok(draw) = <[u8; 32]>::try_from(&*dest) { self.0.lock().unwrap().push(draw); }
        Ok(())
    }
}

struct TestControl {
    process: HostHandle,
    operator: rtdb_adapter_services::admin::root_admin::OperatorDialer,
    _standing: watch::Sender<Standing>,
}

/// A control desk wired directly to the fixture pool's node acts.
pub struct ForkDesk {
    desk: LifecycleDesk,
    pool: Pool,
    caller: CallerScope,
    audience: rtdb_domain::tenant::TenantSelectors,
}

struct LocalActs {
    pool: Pool,
    acts: Arc<LifecycleActs>,
}

#[async_trait::async_trait]
impl ActDispatcher for LocalActs {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _: &DispatchBudget) -> Result<LifecycleOutcome> {
        assert_eq!(pool, &self.pool);
        self.acts.act(act).await
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, _: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        assert_eq!(pool, &self.pool);
        self.acts.read(read).await
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

impl ForkDesk {
    fn order(&self) -> ReceiptKey {
        ReceiptKey {
            issued_at_millis: now_micros().div_euclid(1_000),
            principal: self.caller.principal().to_owned(),
            key: uuid::Uuid::new_v4().simple().to_string(),
        }
    }

    pub async fn prepare(&self, parent_name: &str, child: Db, fork: PreparedFork) -> Result<(LifecycleOutcome, ReceiptKey)> {
        let order = self.order();
        let outcome = self.desk.admit(&self.caller, &order, order.issued_at_millis, LifecycleRequest::PrepareFork {
            reservation: fork.reservation,
            statement: None, audience: None,
            parent: Some(DatabaseName::parse(parent_name)?),
            parent_db: fork.parent,
            child,
            pool: self.pool.clone(),
            cut: fork.cut,
            evidence: fork.evidence,
            filter: fork.filter,
            feed_key: fork.feed_key,
            history_window: fork.window,
            custody_edep: fork.custody_edep,
            purpose: fork.purpose,
        }).await?;
        Ok((outcome, order))
    }

    pub async fn attach(
        &self, child: Db, name: &str, reservation_receipt: ReceiptKey, source: rtdb_cell_registers::records::ForkSource, feed_key: &[u8],
    ) -> Result<LifecycleOutcome> {
        let order = self.order();
        self.desk.admit(&self.caller, &order, order.issued_at_millis, LifecycleRequest::Attach {
            child, name: Some(DatabaseName::parse(name)?), pool: self.pool.clone(), placement: self.pool.clone(),
            source, feed_key: feed_key.to_vec(),
            reservation_receipt, audience: self.audience.clone(), ceilings: Default::default(),
        }).await.map_err(Into::into)
    }
}

impl Drop for TestControl {
    fn drop(&mut self) {
        self.process.kill();
    }
}

/// A temporary directory removed on drop, without a dependency for it.
mod tempdir {
    pub struct Dir(pub std::path::PathBuf);

    impl Dir {
        pub fn new() -> Self {
            let path = std::env::temp_dir().join(format!("rtdb-e2e-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).expect("a temporary directory");
            Self(path)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }
}

impl Cell {
    pub fn new() -> Self { Self::with_keepers(6) }

    /// A cell of `keepers` keepers over three zones.
    pub fn with_keepers(keepers: u128) -> Self {
        // Keepers answer witness requests only for their own cell, as production keepers do.
        let keepers = MemoryKeepers::at_wall_epoch(keepers, 3, LIMITS.quiet_ms(), now_micros())
            .in_cluster(ClusterId::new(CELL).expect("a valid cluster name"))
            .expect("fresh keepers take a cluster");
        let key_files = tempdir::Dir::new();
        keepers.read_keys(rtdb_log::memory::file_key_copies(&key_files.0));
        let register_store = rtdb_store::register::RegisterStore::in_memory();
        Self {
            keepers,
            omit_drop: Arc::default(),
            short_genesis: Arc::default(),
            returns_at_fence: Arc::default(),
            registers: DueStore::new(register_store.space().clone()),
            register_store,
            heads: Arc::new(keyhome::MemoryKeyBucket::new("logkeeper")),
            control: tokio::sync::OnceCell::new(),
            authority: LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::logkeeper()).expect("a fake cell CA"),
            objects: rtdb_blob::memory::MemoryBlobStore::new("objects"),
            key_files,
            witness_ahead: std::sync::Mutex::new(0),
            head_cases: Arc::default(),
            created_keys: Arc::default(),
            draws: Arc::default(),
        }
    }

    pub fn keepers(&self) -> &MemoryKeepers { &self.keepers }

    /// The writer key of `segment`, as whoever stole it would hold it.
    pub fn writer_key(&self, segment: &SegmentRef) -> Arc<logkeeper_contract::Signer> {
        self.draws.0.lock().unwrap().iter().map(logkeeper_contract::Signer::from_seed)
            .find(|signer| signer.public_key() == segment.genesis.segment_key)
            .map(Arc::new).expect("a node of this cell drew the segment's writer key")
    }

    pub fn shorten_successor_genesis(&self, predecessor: SegmentId, stopped: &logkeeper_contract::Member) -> Arc<OnceLock<SegmentId>> {
        let attempt = Arc::new(OnceLock::new());
        let fault = ShortGenesis { predecessor, zone: stopped.zone.clone(), attempt: Arc::clone(&attempt) };
        assert!(self.short_genesis.set(fault).is_ok());
        self.keepers.stop(stopped.keeper);
        attempt
    }

    pub fn omit_keeper_drop(&self, keeper: KeeperId, segment: SegmentId) {
        *self.omit_drop.lock().unwrap() = Some((keeper, segment));
    }

    /// Restarts the stopped `keeper` when a node next fences `segment`: it comes back while that seal is under way.
    pub fn return_at_fence(&self, segment: SegmentId, keeper: KeeperId) {
        *self.returns_at_fence.lock().unwrap() = Some((segment, keeper));
    }

    /// Lets the keeper named to [`Self::omit_keeper_drop`] receive drops again.
    pub fn deliver_keeper_drops(&self) {
        *self.omit_drop.lock().unwrap() = None;
    }

    /// The directory the domain's key media live under.
    pub fn key_files(&self) -> &std::path::Path { &self.key_files.0 }

    pub fn register_store(&self) -> &rtdb_store::register::RegisterStore { &self.register_store }

    pub fn head_objects(&self) -> &keyhome::MemoryKeyBucket { &self.heads }

    /// The storage domain's objects as S3 holds them, by the keys the domain names them with: listed, and read where
    /// they are plaintext, under keyrings of their own that open no unit of the domain.
    pub fn objects(&self) -> Arc<UnitStore> {
        Arc::new(self.open_objects(rtdb_keys::memory::boot_clock_keyrings()).0)
    }

    /// Writes `bytes` at `key` past every unit store, over what is there.
    pub async fn plant(&self, key: &rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_store::unit_name::stored_key(key).unwrap();
        if let rtdb_blob::CreateOutcome::Occupied = self.objects.create(&stored, bytes.clone()).await.unwrap() {
            let current = self.objects.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
            assert!(matches!(self.objects.replace(&stored, &current.tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
        }
    }

    /// Deletes `key` past the domain's retirement, as an object that the provider lost.
    pub async fn lose(&self, key: &rtdb_blob::key::ObjectKey) {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_store::unit_name::stored_key(key).unwrap();
        let current = self.objects.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
        assert!(self.objects.delete_tagged(&stored, &current.tag).await.unwrap().is_deleted(), "{key} is lost");
    }

    /// Reads the provider bytes of a domain object without opening any unit keys.
    pub async fn stored_object(&self, key: &rtdb_blob::key::ObjectKey) -> rtdb_blob::error::Result<bytes::Bytes> {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_store::unit_name::stored_key(key)?;
        self.objects.read(&stored, None, &rtdb_blob::ReadContext::foreground()).await
    }

    /// A bucket of its own holding the units S3 holds now, as their sealed bytes, and their keys: a backup taken now.
    pub async fn backup_units(&self) -> (Arc<rtdb_blob::memory::MemoryBlobStore>, Vec<rtdb_blob::key::ObjectKey>) {
        use rtdb_blob::BlobStore as _;
        let backup = rtdb_blob::memory::MemoryBlobStore::new("backup");
        let mut units = Vec::new();
        for object in self.objects().list(None).await.unwrap() {
            if rtdb_unit_store::unit_name::is_unit(&object.key) {
                let stored = rtdb_unit_store::unit_name::stored_key(&object.key).unwrap();
                let sealed = self.stored_object(&object.key).await.unwrap();
                backup.create(&stored, sealed).await.unwrap();
                units.push(object.key);
            }
        }
        (backup, units)
    }

    /// The domain's units at the provider leaf, opened under `keyrings` as a node opens them, with the leaf's
    /// retirement.
    fn open_objects(&self, keyrings: Arc<UnitKeyrings>) -> (rtdb_unit_store::unit_store::UnitStore, rtdb_blob::ProviderSpaces, rtdb_blob::RetirementHandle) {
        let (opened, retirement) = self.objects.open_with_retirement(rtdb_effects::system::monotonic(), &rtdb_blob::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(),
            opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        (units, spaces, retirement)
    }

    async fn start_control(&self) -> Result<TestControl> {
        let pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let node = rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap();
        let subject = NodeSubject::member(node, PoolAddress::new(CELL, pool.as_str())?);
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &self.authority.caller(subject), self.authority.trust(), SystemTime::now()).await?;
        let (standing, certification) = watch::channel(Standing::Serving { not_after: identity.not_after() });
        let effects = rtdb_effects::system::effects();
        let network = Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone()));
        let operator = rtdb_adapter_services::admin::root_admin::OperatorDialer::new(
            network.clone(), self.authority.operator(rtdb_effects::system::entropy().as_ref(), rtdb_identity::OperatorSubject::new(CELL, "tester")?)?,
            rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(effects.wall()),
        );
        let spec = ProcessSpec { probe: None, role: Role::Control(ControlSections {
            peer: "[::1]:0".parse().unwrap(), operator: "[::1]:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: Duration::from_secs(60), modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }) };
        let providers = Providers::Control(ControlProviders {
            effects,
            identity,
            certification: Certification::Fixed(certification),
            registers: self.register_store.space().clone(),
            heads: rtdb_log::scoped_head::HeadCensus::new(self.heads.clone()),
            region_recovery: None,
            network,
        });
        let (process, driver) = Box::pin(assemble(spec, providers)).await?;
        let mut lifecycle = process.lifecycle();
        let control = TestControl { process, operator, _standing: standing };
        tokio::spawn(driver.run());
        // Serving starts after the Control lease is active in its roster.
        lifecycle.serving().await?;
        Ok(control)
    }


    /// Ends the Control process, and no other starts.
    pub async fn kill_control(&self) {
        let control = self.control.get().expect("a node started");
        control.process.kill();
        control.process.lifecycle().stopped().await;
    }

    pub async fn create(&self, name: &str, owner: &Node) -> Result<Db> {
        use rtdb_cell::admin::{Reply, Request};
        use rtdb_domain::{names::CellName, tenant::TenantSelectors};

        let control = self.control.get().ok_or_else(|| Anomaly::from_code(CREATE, "The test cell has no Control process"))?;
        let endpoint = control.process.lifecycle().serving().await?.operator
            .ok_or_else(|| Anomaly::from_code(CREATE, "The test Control process has no operator address"))?;
        let addr = peer::advertised(&endpoint, None)?;
        let pool = owner.pool();
        let tenant_grants = TenantSelectors::for_local(CellName::try_from(CELL.to_owned())?, "rtdb", rtdb_domain::tenant::AccountIncarnation::ROOT, None)?;
        let reply = control.operator.request_admin(&addr, Request::Create {
            name: name.to_owned(),
            pool: pool.clone(),
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            window_secs: Some(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW.as_secs()),
            stale_work_bound_micros: None,
            tenant_grants: Some(tenant_grants),
            explicit_ceilings: Default::default(),
        }).await?;
        match reply {
            Reply::Created { name: created, db, scope }
                if created == name && scope.pool == pool && scope.cell.as_str() == CELL && scope.r#ref.database_id == db => Ok(db),
            other => Err(Anomaly::from_code(CREATE, format!("Control did not create {name} in {pool}: {other:?}"))),
        }
    }

    /// Sends `request` to the Control process as its operator does.
    pub async fn admin(&self, request: rtdb_cell::admin::Request) -> Result<rtdb_cell::admin::Reply> {
        let control = self.control.get().expect("a node started");
        let endpoint = control.process.lifecycle().serving().await?.operator.expect("Control serves operators");
        control.operator.request_admin(&peer::advertised(&endpoint, None)?, request).await
    }

    pub async fn fork_desk(&self, node: &Node) -> Result<ForkDesk> {
        let pool = node.pool();
        let records = self.registers.control_records();
        let class = rtdb_cell_registers::pool_class::PoolClass::parse("standard")?;
        records.bind_pool_class(&pool, &class).await?;
        let domain = rtdb_identity::issuer_records::StorageBinding::in_memory(node.storage().domain_name());
        records.bind_pool_domain(&pool, &domain).await?;
        let acts = LocalActs { pool: pool.clone(), acts: Arc::clone(node.acts()) };
        let principal = "rtdb".to_owned();
        let caller = CallerScope::Pool { principal: principal.clone(), pool: pool.clone() };
        let audience = rtdb_domain::tenant::TenantSelectors::for_local(rtdb_domain::names::CellName::try_from(CELL.to_owned())?, &principal, rtdb_domain::tenant::AccountIncarnation::ROOT, None)?;
        let desk = LifecycleDesk::new(
            &rtdb_effects::system::effects(),
            rtdb_store::register::Cell::new(CELL), records, Default::default(),
            60_000, Arc::new(acts), Duration::from_secs(60),
        );
        Ok(ForkDesk { desk, pool, caller, audience })
    }

    /// Move the named database through the Control lifecycle desk and read
    /// the landed route at the generation returned to the operator.
    pub async fn move_to(&self, db: Db, name: &str, to: &Node) -> Result<rtdb_cell_registers::records::RouteRecord> {
        use rtdb_cell::admin::{Reply, Request};

        let control = self.control.get().ok_or_else(|| Anomaly::from_code(MOVE, "The test cell has no Control process"))?;
        let endpoint = control.process.lifecycle().serving().await?.operator
            .ok_or_else(|| Anomaly::from_code(MOVE, "The test Control process has no operator address"))?;
        let addr = peer::advertised(&endpoint, None)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let reply = loop {
            match control.operator.request_admin(&addr, Request::Move { name: name.to_owned(), to_pool: to.pool() }).await {
                Err(error) if matches!(error.kind, rtdb_value::error::Kind::Busy(_)) && tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                outcome => break outcome?,
            }
        };
        let Reply::Routed { name: moved, pool, route_generation } = reply else {
            return Err(Anomaly::from_code(MOVE, format!("Control did not land {name}: {reply:?}")));
        };
        let route = self.registers.control_records().read_route(&rtdb_cell_registers::records::Cell::new(CELL), db).await?
            .map(|record| record.value)
            .filter(|record| moved == name && record.pool == pool && pool == to.pool() && record.generation == route_generation)
            .ok_or_else(|| Anomaly::from_code(MOVE, format!("Control did not publish the returned route for {name}")))?;
        Ok(route)
    }

    async fn wait_for_member(&self, pool: &Pool, node: &rtdb_store::register::NodeId) -> Result<()> {
        let records = self.registers.control_records();
        tokio::time::timeout(Duration::from_secs(5), async {
            while records.read_member(pool, node).await?.is_none() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        }).await.map_err(|_| Anomaly::from_code(CREATE, format!("Test member {node} did not register in {pool}")))?
    }

    /// Starts one node of the pool `POOL`.
    pub async fn start_node(&self) -> Result<Node> { self.start_node_with(NodeOptions::default()).await }

    /// Starts one node of `pool`.
    pub async fn start_node_in(&self, pool: &str) -> Result<Node> {
        self.start_node_with(NodeOptions { pool: pool.into(), ..NodeOptions::default() }).await
    }

    /// Starts one node as `options` says.
    pub async fn start_node_with(&self, options: NodeOptions) -> Result<Node> {
        self.control.get_or_try_init(|| Box::pin(self.start_control())).await?;
        let subject = NodeSubject::member(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            PoolAddress::new(CELL, options.pool.as_str())?,
        );
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &self.authority.caller(subject), self.authority.trust(), SystemTime::now()).await?;
        let me = identity.key().digest();
        let scope = fixture_scope(&options.pool)?;
        let port: Arc<dyn KeeperPort> = Arc::new(KeeperFaultLink {
            port: self.keepers.port(me, KeeperNodeId(identity.node().as_uuid().as_u128()), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool)),
            omit: Arc::clone(&self.omit_drop),
            short: Arc::clone(&self.short_genesis),
            returns: Arc::clone(&self.returns_at_fence),
            keepers: self.keepers.clone(),
        });
        let placed = self.keepers.members().into_iter().filter(|member| !options.avoided.contains(&member.keeper)).collect();
        let mut config = LogConfig::new(Q);
        config.call_timeout = Duration::from_millis(300);
        config.retries = 1;
        config.fresh_deadline = Duration::from_secs(3);
        if let Some(lifetime) = options.segment_lifetime { config.segment_lifetime = lifetime; }
        if let Some(records) = options.max_segment_records { config.max_segment_records = records; }
        let (home, kms) = self.key_home().await?;
        let kept_keys = Arc::new(keyhome::SegmentKeys::new(Arc::clone(home.storage()), kms));
        let pool_keks = Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks::new(Arc::clone(&kept_keys)));
        let segment_keys = Arc::new(CreatedKeys {
            home: kept_keys,
            created: Arc::clone(&self.created_keys),
        });
        // The log's checkpoints name roots by digest, and the node's databases share the one resolver of them.
        let parent_roots = Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::reading(self.keepers.identities()));
        let own_keepers = Arc::clone(&port);
        let mut log_ports = rtdb_log::keeper::node_ports(&rtdb_effects::system::effects());
        log_ports.entropy = self.draws.clone();
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(port, rtdb_log::keeper::Placement::Static(placed)),
            self.head_registers(), scope.cell.clone(), scope.pool.clone(), LIMITS.quiet_ms(), config,
            self.keepers.identities(), segment_keys, log_ports)
            .map_err(|error| Anomaly::from_code(LOG_TIER_2, error.to_string()))?
            .with_frame_facts(rtdb_host::database_runtime::install().frame_facts());
        let logs: Arc<dyn PoolLogs> = Arc::new(TierLogs { tier, own: scope, own_keepers, verifier: self.keepers.identities() });

        let yaml = format!("compactor: {{threads: 0}}\nauthn: !SingleRootUser {{password: {PGWIRE_PASSWORD}}}");
        let configuration = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(&yaml)?, std::time::UNIX_EPOCH)?;
        let keys = rcgen::generate_simple_self_signed(vec![PGWIRE_TLS_NAME.to_owned()]).expect("a pgwire fixture identity");
        let mut roots = rustls::RootCertStore::empty();
        roots.add(keys.cert.der().clone()).expect("the pgwire fixture certificate");
        let pgwire_tls = Arc::new(rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().expect("the fixture TLS provider supports the default versions")
            .with_root_certificates(roots).with_no_client_auth());
        // The fixture's pgwire front: direct TLS under the fixture identity, as a node's client front terminates it.
        let pgwire_acceptance = Arc::new(rtdb_net::tls::Acceptance::Tls(Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions().expect("the fixture TLS provider supports the default versions")
                .with_no_client_auth()
                .with_single_cert(vec![keys.cert.der().clone()], rustls::pki_types::PrivateKeyDer::Pkcs8(keys.signing_key.serialize_der().into()))
                .expect("the pgwire fixture identity"),
        )));
        let memory = MemoryBudget::new(configuration.node_options(ALLOCATION_LIMIT)?.execution_memory_bytes);
        let placed = HostedOptions::default();
        let effects = rtdb_effects::system::effects();
        let network = Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone()));
        let listener = network.bind("[::1]:0".parse::<std::net::SocketAddr>().unwrap().into()).await?;
        let addr = peer::advertised(&listener.local_addr(), None)?;
        // Every node of the test cell seals portable session state under the one key its pool shares.
        let session_state = rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x53; 32]));
        let (server, driver) = Box::pin(ServerDriver::open_hosted_application(configuration, ALLOCATION_LIMIT, Arc::clone(&memory), placed, session_state, effects.clone(), network.clone())).await?;
        let node_id = rtdb_store::register::NodeId::new(identity.node().to_string());
        let pool = Pool::new(options.pool.as_str());
        let membership = Arc::default();
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        // As a process has it: a node writes its own pool's queue and asks the others.
        let other_pools = PeerPoolDues::new(
            rtdb_store::register::Cell::new(CELL), pool.clone(), logs.of(&pool).await?, self.registers.control_records(),
            peer::Dialer::new(network.clone(), identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(effects.wall()))?,
        );
        let registers = self.registers.clone().with_peers(Arc::new(other_pools));
        let (opener, collection, jobs, keyrings) = self.domain(&registers, &memory, &pool, &node_id, Arc::clone(&parent_roots), incidents.clone(), &logs).await?;
        let databases = Arc::new(DomainDatabases { opener, collection, jobs, membership: Arc::clone(&membership) });
        let mut pgwire_listener = network.bind("[::1]:0".parse::<std::net::SocketAddr>().unwrap().into()).await?;
        let pgwire = pgwire_listener.local_addr().as_tcp()
            .ok_or_else(|| Anomaly::from_code(PGWIRE, "The fixture's pgwire front is not a TCP listener"))?;
        let pgwire_service = server.pgwire().cloned()
            .ok_or_else(|| Anomaly::from_code(PGWIRE, "The node serves no pgwire"))?;
        let (_standing, standing) = watch::channel(Standing::Serving { not_after: identity.not_after() });
        let installation = rtdb_host::database_runtime::install();
        let job_network: Arc<dyn rtdb_net::Network> = network.clone();
        let views = rtdb_cell::cut_views::CutViews::new(
            pool.clone(), logs.of(&pool).await?, databases.opener.clone(),
            Arc::clone(&databases.opener.settings().memory),
            usize::try_from(databases.opener.settings().cache_bytes).unwrap_or(usize::MAX),
            options.admission.max_open,
        );
        let opened = rtdb_identity::issuer_records::StorageBinding::in_memory(DOMAIN);
        self.registers.control_records().bind_pool_domain(&pool, &opened).await?;
        let pool_acts = Arc::new(rtdb_cell::agent::pool_acts::PoolActs::new(network.clone(), &identity, Arc::clone(effects.wall()))?);
        let agent = Agent::new(AgentParts {
            due_budget: rtdb_cell::maintenance::due_runner::DueBudget::default(),
            network,
            job_client: rtdb_identity::network_caps::bind(
                rtdb_identity::network_caps::JobClient, &job_network,
                &rtdb_identity::network_caps::MemberContext {
                    identity: identity.clone(), wall: Arc::clone(effects.wall()),
                },
            )?,
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::clone(effects.wall()),
            identity: identity.clone(),
            registers,
            logs: LifecycleLogs { pools: Arc::clone(&logs), parent_roots: Some(parent_roots) },
            databases: Arc::clone(&databases) as Arc<dyn WriterDatabases>,
            opened,
            attachments: Arc::new(server.node().clone()),
            addr,
            standing,
            store_admitted: watch::channel(true).1,
            pool_acts,
            read_placement: None,
            views,
            options: AgentOptions {
                member_ttl: MEMBER_TTL, admission: options.admission,
                reseal_every: options.writer_tick.unwrap_or(Duration::from_millis(250)),
                job_every: options.job_every.unwrap_or(AgentOptions::default().job_every),
                ..AgentOptions::default()
            },
        }).await?;
        let cancellation = CancellationToken::new();
        let mut tasks = JoinSet::new();
        tasks.spawn(driver.run());
        {
            let cancellation = cancellation.clone();
            tasks.spawn(async move {
                loop {
                    let stream = tokio::select! {
                        _ = cancellation.cancelled() => return Ok(()),
                        accepted = pgwire_listener.accept() => accepted?,
                    };
                    let (acceptance, pgwire) = (Arc::clone(&pgwire_acceptance), pgwire_service.clone());
                    tokio::spawn(async move {
                        if let Ok(stream) = stream.secure_server(&acceptance, Duration::from_secs(10)).await {
                            let _ = pgwire.serve_connection(stream);
                        }
                    });
                }
            });
        }
        let handler = Arc::new(NodeHandler {
            node: Arc::clone(&agent),
            records: self.registers.control_records(),
            wall: Arc::clone(effects.wall()),
            extension_protocols: vec![Arc::new(peer::idle_owner::IdleOwnerProtocol::new(Arc::clone(&agent), rtdb_adapter_services::idle_owner::MarkTransport::new(&rtdb_budget::memory::MemoryBudget::new(64 << 20))))],
            member_routes: Vec::new(),
            grpc: None,
            roots_rotated: Arc::new(|_| {}),
            membership,
            partner: None,
            images: None,
            served: logs.of(&pool).await?,
            keeper_probe: None,
            pool_keks,
            asked: AskedWindows::new(Arc::clone(effects.monotonic())),
            controls: peer::control_entries::ControlEntries::new(
                self.registers.control_records(), agent.seats().cell().clone(), Arc::clone(effects.wall()), Arc::clone(effects.monotonic()),
            ),
        });
        tasks.spawn(peer::serve(listener, Arc::default(), effects.monotonic().clone(), identity.clone(), Arc::clone(effects.wall()), handler, cancellation.clone()));
        let agent_task = {
            let agent = Arc::clone(&agent);
            let cancellation = cancellation.clone();
            tasks.spawn(async move { tokio::join!(agent.watch(cancellation.clone()), Arc::clone(&agent).run(cancellation)); Ok(()) })
        };
        let heads = rtdb_cell::head_access::HeadAccess::new(self.registers.clone(), logs, None, agent.acts().cell().clone());
        self.wait_for_member(&pool, &node_id).await?;
        Ok(Node { identity, me, pool: options.pool, databases, keyrings, incidents, agent, heads, server, pgwire, pgwire_tls, cancellation, agent_task, tasks, keepers: self.keepers.clone(), _standing })
    }

    /// K_S of `segment` of `db` under `pool`'s KEK, read through the key home's segment-key client
    /// (`keyhome::SegmentKeys`, a fresh one with nothing cached) from `keys/e2e/log/<log>/seg/<segment>`.
    pub async fn segment_key(&self, pool: &str, db: Db, segment: SegmentId) -> Result<SegmentKey> {
        let (home, kms) = self.key_home().await?;
        match keyhome::SegmentKeys::new(Arc::clone(home.storage()), kms).segment_key(pool, log_address::log_id(db.0), segment).await {
            Ok(key) => Ok(SegmentKey::Present(key)),
            Err(keyhome::Error::Punctured) => Ok(SegmentKey::Retired),
            Err(keyhome::Error::NotFound(_)) => Ok(SegmentKey::Absent),
            Err(error) => Err(Anomaly::from_code(KEY_HOME, error.to_string())),
        }
    }

    /// The CAS attempts for confirmed head records of `db`, in version order.
    pub fn head_cases(&self, db: Db) -> HeadCases {
        let cases = self.head_cases.lock().unwrap();
        let of = |records: &[HeadRecord]| -> Vec<HeadRecord> {
            records.iter().filter(|record| record.log_ref.log == log_address::log_id(db.0)).cloned().collect()
        };
        let mut applied = of(&cases.applied);
        // Two nodes' puts may push out of the order the store applied them in; a register's versions are that order.
        applied.sort_by_key(|record| record.version);
        // Publishing a newer recorded cut can rewrite the register envelope
        // while leaving its logical HeadRecord unchanged.
        applied.dedup();
        HeadCases { applied, lost: of(&cases.lost) }
    }

    /// Every `K_S` a node of the cell asked to create, with the data key it wraps, in the order asked. A create is
    /// recorded before it is written, so every key file's create is here once the file exists.
    pub fn created_keys(&self) -> Vec<(SegmentId, [u8; 32])> { self.created_keys.lock().unwrap().clone() }

    /// The heads, and beside them in the cell's registers what a node keeps of each, as a process of the host sees them.
    fn head_registers(&self) -> Arc<dyn Objects> {
        let heads = Arc::new(HeadRegisters { store: self.heads.clone(), cases: Arc::clone(&self.head_cases) });
        Arc::new(rtdb_cell_custody::head_objects::HeadObjects::new(heads, self.register_store.space().clone()))
    }

    /// Every database and segment with an object under `keys/e2e/log/<log>/seg/` in the key home's primary bucket,
    /// tombstones included. The raw home listing includes every key object.
    pub async fn segment_keys(&self) -> Result<Vec<(Db, SegmentId)>> {
        use logkeeper_proto::Bucket as _;
        let primary = keyhome::FileKeyBucket::new("primary", self.key_files.0.join("primary"));
        let home = logkeeper_proto::key_home_prefix(DOMAIN);
        let names = primary.list(&format!("{home}log/")).await
            .map_err(|error| Anomaly::from_code(KEY_HOME, format!("{error:?}")))?;
        let mut keys = Vec::new();
        for name in names {
            let invalid = || Anomaly::from_code(KEY_HOME, format!("invalid segment name {name:?}"));
            let path = name.strip_prefix(&home).ok_or_else(invalid)?;
            let id = path.strip_prefix("log/").and_then(|name| name.split_once('/'))
                .and_then(|(id, _)| u128::from_str_radix(id, 16).ok()).ok_or_else(invalid)?;
            let prefix = keyhome::seg_prefix(logkeeper_contract::LogId(id));
            let segment = keyhome::parse_canonical_segment_name(&prefix, path).ok_or_else(invalid)?;
            keys.push((Db(uuid::Uuid::from_u128(id)), segment));
        }
        keys.sort();
        Ok(keys)
    }

    /// The records `keeper` holds for `segment` of a database in `pool`, as it stores them, read at that keeper alone
    /// by an in-scope caller that is not the writer. A keeper that holds nothing for it (dropped, never placed)
    /// answers its refusal.
    pub async fn stored(&self, pool: &str, keeper: KeeperId, segment: SegmentId) -> Result<std::result::Result<Vec<(Lsn, Record)>, SegRefusal>> {
        let reader = RawKeeper::new(&self.keepers, [0xE2; 32], KeeperNodeId(0), CELL, pool, false)?;
        let mut held = Vec::new();
        let mut from = Lsn(0);
        loop {
            match reader.call(keeper, SegRequest::Read { segment, from, max: 256 }).await? {
                SegReply::Records { records, .. } if records.is_empty() => return Ok(Ok(held)),
                SegReply::Records { records, .. } => {
                    from = Lsn(records.last().expect("a page with records").0.0 + 1);
                    held.extend(records);
                }
                SegReply::Refused(SegRefusal::Trimmed { base }) if from == Lsn(0) && base > from => {
                    from = base;
                }
                SegReply::Refused(refusal) => return Ok(Err(refusal)),
                other => return Err(Anomaly::from_code(STORED, format!("a read answered {other:?}"))),
            }
        }
    }

    /// A node certificate for `{CELL, pool}` and a fresh node id over `key`, as the cell's CA issues it, and what a
    /// keeper derives from it: the names it carries and the key's digest.
    pub async fn certificate(&self, pool: &str, key: &NodeKey) -> Result<Certified> {
        let port = self.authority.caller(NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), PoolAddress::new(CELL, pool)?));
        let certificate = port.obtain(key).await?;
        port.verify(certificate.chain(), SystemTime::now())
    }

    /// Keeper requests as `certified` speaks them: its key, cell and pool, as a keeper derives them from the
    /// authenticated peer.
    pub fn raw_keeper(&self, certified: &Certified) -> Result<RawKeeper> {
        let writes = certified.role == rtdb_identity::PoolRole::Member;
        RawKeeper::new(&self.keepers, certified.key, KeeperNodeId(certified.node.as_uuid().as_u128()), &certified.scope.cell, &certified.scope.pool, writes)
    }

    /// Moves every keeper's clock `by` further ahead: the time keepers witness, and so `LogApi::witness`, moves; the
    /// nodes' wall clocks do not.
    pub fn advance_witness(&self, by: Duration) {
        let mut ahead = self.witness_ahead.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *ahead += i64::try_from(by.as_micros()).expect("a step that fits in µs");
        for member in self.keepers.members() {
            self.keepers.skew(member.keeper, *ahead);
        }
    }

    /// Keeper-witnessed time for the cell, as a node of `pool` asks it (`LogApi::witness`): no write, no segment.
    pub async fn witness(&self, pool: &str) -> Result<TimeWitness> {
        let group = log_address::group_ref(&fixture_scope(pool)?);
        let port: Arc<dyn KeeperPort> = self.keepers.port([0xE2; 32], KeeperNodeId(0), group.cluster.clone(), group.owner.clone());
        let (home, kms) = self.key_home().await?;
        let log = logkeeper::Log::new(
            port, self.head_registers(), Arc::new(keyhome::SegmentKeys::new(Arc::clone(home.storage()), kms)),
            logkeeper::KeeperSet::new(self.keepers.members()), group.cluster.clone(), group.owner.clone(), LogConfig::new(Q),
            self.keepers.identities(),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).map_err(|error| Anomaly::from_code(WITNESS_2, error))?;
        let witnessed = log.witness(&group).await
            .map_err(|error| Anomaly::from_code(WITNESS, format!("{error:?}")))?;
        Ok(witnessed.time)
    }

    /// The node's own opening of the pool's storage domain over the cell's shared media, reporting to and reading from
    /// `pool`'s registers as `node`, as `rtdb_host::process::node_domain` opens it over S3, the key buckets and KMS.
    async fn domain(
        &self, registers: &DueStore, memory: &Arc<MemoryBudget>, pool: &Pool, node: &rtdb_store::register::NodeId,
        parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
        incidents: Arc<dyn rtdb_observe::IncidentSink>, logs: &Arc<dyn PoolLogs>,
    ) -> Result<(DatabaseOpener, Arc<rtdb_erasure::DomainCollection>, Arc<rtdb_maintenance::jobs::DomainJobs>, Arc<UnitKeyrings>)> {
        let domain = rtdb_domain::storage_domain::StorageDomain::new(DOMAIN)?;
        let keys = rtdb_keys::BucketKeyService::files(domain.clone(), self.key_files.0.clone(), Default::default(), &rtdb_effects::system::effects()).await?;
        let (home, kms) = self.key_home().await?;
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::clone(&home), Arc::clone(&kms)))));
        let (units, _, objects) = self.open_objects(Arc::clone(&keyrings));
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let lineage_secrets = Arc::new(rtdb_lineage::birth_records::family_secrets(Arc::clone(&store), Arc::clone(keyrings.lineages())));
        let effects = rtdb_effects::system::effects();
        let settings = DatabaseSettings {
            staging_stock_bytes: 64 << 20,
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::clone(effects.wall()),
            limits: rtdb_catalog::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            // Every acknowledged batch is due a flush at once, so roots follow writes closely.
            flush_max_age: Duration::ZERO,
            cache_bytes: 16 << 20,
            memory: memory.scope(),
            buffer_bytes: 16 << 20,
            lineage_secrets,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            hold_lease: rtdb_lineage::lineage::fork_fence::FENCE_LEASE,
        };
        let (keys, retirement) = keys.with_retirement();
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(retirement),
            rtdb_erasure::CollectionParts {
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), Duration::from_secs(60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers: self.registers.directory().shared().clone(),
                incidents: Arc::clone(&incidents),
                terminals: Some(rtdb_cell::databases::terminal_retention(&self.registers, rtdb_store::register::Cell::new(CELL))),
                objects: rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(objects)),
            },
        ));
        let mut ports = rtdb_host::database_runtime::install().pool_ports(registers, &rtdb_store::register::Cell::new(CELL), pool, node, &domain, Arc::clone(keyrings.clock()));
        ports.equivocations = Some(Arc::new(rtdb_cell::lifecycle::equivocation::PoolEquivocations::new(
            rtdb_cell::lifecycle::pool_heads::PoolHeads::new(
                rtdb_store::register::Cell::new(CELL), pool.clone(), logs.of(pool).await?, Arc::clone(logs), self.registers.control_records(),
            ),
            Arc::clone(effects.monotonic()),
        )));
        let opener = DatabaseOpener::new(OpenerParts {
            replication: logkeeper_contract::Replication::Standard,
            interpreters: rtdb_host::database_runtime::install().interpreters(),
            domain: domain.clone(),
            units: units.clone(),
            keys,
            settings: settings.clone(),
            parent_roots,
            incidents,
            reclaim: collection.clone(),
            ports,
        })?;
        let jobs = Arc::new(rtdb_maintenance::jobs::DomainJobs::new(
            rtdb_maintenance::MergeConfig::new(std::env::temp_dir()),
            domain, units, Arc::clone(opener.page_cache()), Arc::clone(&settings.lineage_secrets), collection.clone(),
            rtdb_engine::node_assembly::default_derived_kinds(), Arc::clone(&settings.memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        ).with_head_codec(opener.head_codec()));
        Ok((opener, collection, jobs, keyrings))
    }

    /// The domain's key home over the cell's key files, as each node opens it: segment keys and lineage secrets alike.
    async fn key_home(&self) -> Result<(Arc<rtdb_keys::keyrings::PublicationKeyHome>, Arc<dyn keyhome::Kms>)> {
        let key_home = |error: keyhome::Error| Anomaly::from_code(KEY_HOME, error.to_string());
        let root = &self.key_files.0;
        let kms: Arc<dyn keyhome::Kms> = Arc::new(keyhome::FileKms::open(root.join("kms.key"), rtdb_effects::system::entropy()).map_err(key_home)?);
        let home = Arc::new(rtdb_keys::keyrings::PublicationKeyHome::open_on(
            DOMAIN,
            Arc::new(keyhome::FileKeyBucket::new("primary", root.join("primary"))),
            Arc::new(keyhome::FileKeyBucket::new("secondary", root.join("secondary"))),
            &rtdb_keys::keyrings::HomeMedium::LocalFiles,
            keyhome::KeyRuntime::host(),
        ).await.map_err(key_home)?);
        Ok((home, kms))
    }
}

impl Default for Cell {
    fn default() -> Self { Self::new() }
}

/// Keeper requests sent as one caller: a key digest inside one `{cell, pool}`, as a keeper derives them from the
/// certificate the caller presents.
pub struct RawKeeper(Arc<dyn KeeperPort>);

impl RawKeeper {
    /// `writes` is the access a data-pool certificate states (B29); a control or ingress certificate names no caller.
    fn new(keepers: &MemoryKeepers, key: [u8; 32], node: KeeperNodeId, cell: &str, pool: &str, writes: bool) -> Result<Self> {
        use logkeeper_contract::{OwnerGroup, Role, Zone};

        let cluster = ClusterId::new(cell).ok_or_else(|| Anomaly::from_code(CELL_2, "not a cell name"))?;
        let group = |pool| Ok::<_, Anomaly>(log_address::group_id(&fixture_scope(pool)?.pool));
        let role = match pool {
            OwnerGroup::KEEPERS => Role::Keeper(Zone::new("use1-az1").unwrap()),
            rtdb_identity::CONTROL_POOL | rtdb_identity::INGRESS_POOL => {
                return Err(Anomaly::from_code(POOL_2, "a control or ingress certificate reaches no keeper"));
            }
            _ if writes => Role::Writer(group(pool)?),
            _ => Role::Reader(group(pool)?),
        };
        Ok(Self(keepers.port_in(key, node, cluster, role)))
    }

    /// One request to `keeper`.
    pub async fn call(&self, keeper: KeeperId, request: SegRequest) -> Result<SegReply> {
        self.0.call(keeper, request).await.map_err(|error: PortError| {
            Anomaly::from_code(KEEPER, format!("keeper {keeper:?}: {error:?}"))
        })
    }
}

fn fixture_scope(pool: &str) -> Result<Scope> {
    rtdb_cell_registers::pool_name::data_pool(pool)?;
    Ok(Scope { cell: CELL.to_owned().try_into()?, pool: PoolId::new(DOMAIN.to_owned().try_into()?, pool.to_owned().try_into()?) })
}

struct TierLogs {
    tier: LogTier,
    own: Scope,
    own_keepers: Arc<dyn logkeeper::KeeperPort>,
    verifier: Arc<logkeeper_testkit::TestIdentities>,
}

#[async_trait::async_trait]
impl PoolLogs for TierLogs {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let scope = fixture_scope(pool.as_str())?;
        let log = self.tier.log().map_err(|error| Anomaly::from_code(LOG_TIER, error.to_string()))?;
        let own = scope == self.own;
        let log = PoolLog::new(log, Arc::clone(&self.verifier) as Arc<dyn logkeeper_contract::EvidenceVerifier>, LIMITS, scope).with_scoped_heads(self.tier.scoped_heads());
        Ok(if own { log.with_own_keepers(Arc::clone(&self.own_keepers)) } else { log })
    }
}

/// Records the Logkeeper head comparisons made by the fixture's writers.
struct HeadRegisters {
    store: Arc<keyhome::MemoryKeyBucket>,
    cases: Arc<std::sync::Mutex<HeadCases>>,
}

type SegmentKeyCreation = (SegmentId, [u8; 32]);

/// The key home's segment keys, recording each create on the cell.
struct CreatedKeys {
    home: Arc<keyhome::SegmentKeys>,
    created: Arc<std::sync::Mutex<Vec<SegmentKeyCreation>>>,
}

impl SegmentKeys for CreatedKeys {
    fn retirement_inventory<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId,
    ) -> std::result::Result<Option<Box<dyn logkeeper_contract::RetirementInventory + 'a>>, logkeeper_contract::SegmentKeyObservationError> {
        self.home.retirement_inventory(scope)
    }

    fn create<'a>(&'a self, log: &'a LogRef, segment: SegmentId, expected: HeadVersion, key: &'a Key32) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        self.created.lock().unwrap().push((segment, *key.as_bytes()));
        self.home.create(log, segment, expected, key)
    }

    fn get<'a>(&'a self, log: &'a LogRef, segment: SegmentId) -> BoxFuture<'a, std::result::Result<ContractSegmentKey, SegmentKeyError>> {
        self.home.get(log, segment)
    }

    fn delete<'a>(&'a self, key: &'a logkeeper_contract::DeadKey) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        self.home.delete(key)
    }

    fn retirement_log<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, after: Option<logkeeper_contract::LogId>,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::LogId>, logkeeper_contract::SegmentKeyObservationError>> {
        self.home.retirement_log(scope, after)
    }

    fn list_page<'a>(
        &'a self, log: logkeeper_contract::LogId, after: Option<logkeeper_contract::SegmentId>, limit: usize, remaining: std::time::Duration,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::ListedSegmentKeyPage, logkeeper_contract::SegmentKeyError>> {
        self.home.list_page(log, after, limit, remaining)
    }

    fn inspect_live<'a>(
        &'a self, log: logkeeper_contract::LogId, segment: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> {
        self.home.inspect_live(log, segment)
    }

    fn retirement_candidates<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, log: logkeeper_contract::LogId, after: Option<logkeeper_contract::SegmentId>, limit: usize,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<(Vec<logkeeper_contract::SegmentId>, Option<logkeeper_contract::SegmentId>), logkeeper_contract::SegmentKeyObservationError>> {
        self.home.retirement_candidates(scope, log, after, limit)
    }

    fn follow_retirement<'a>(
        &'a self,
        scope: &'a logkeeper_contract::ScopeId,
        log: logkeeper_contract::LogId,
        segment: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<bool, logkeeper_contract::SegmentKeyObservationError>> {
        self.home.follow_retirement(scope, log, segment)
    }

    fn observe_retirement<'a>(
        &'a self,
        scope: &'a logkeeper_contract::ScopeId,
        log: logkeeper_contract::LogId,
        segment: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<logkeeper_contract::SegmentKeyRetirement, logkeeper_contract::SegmentKeyObservationError>> {
        self.home.observe_retirement(scope, log, segment)
    }

    fn list<'a>(&'a self, log: logkeeper_contract::LogId) -> BoxFuture<'a, std::result::Result<Vec<ListedSegmentKey>, SegmentKeyError>> {
        self.home.list(log)
    }
}

/// Head register CASes, as [`Cell::head_cases`] answers them.
#[derive(Debug, Default)]
pub struct HeadCases {
    pub applied: Vec<HeadRecord>,
    pub lost: Vec<HeadRecord>,
}

impl Objects for HeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        self.store.get(key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: bytes::Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            // Only confirmed head records belong in the trace. The same register also
            // holds pending restores and fences for databases discarded before birth.
            let record = rtdb_log::scoped_head::decode_head_record(&bytes);
            let result = self.store.put_if(key, bytes, condition).await;
            if let Some(record) = record {
                match &result {
                    Ok(_) => self.cases.lock().unwrap().applied.push(record),
                    Err(RegisterError::Lost) => self.cases.lock().unwrap().lost.push(record),
                    Err(_) => {}
                }
            }
            result
        })
    }
}

/// The node's databases over its own opening of the storage domain, as `rtdb_cell::databases::writer_databases` builds them.
struct DomainDatabases {
    opener: DatabaseOpener,
    collection: Arc<rtdb_erasure::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    membership: Arc<rtdb_cell_membership::membership::Membership>,
}

#[async_trait::async_trait]
impl WriterDatabases for DomainDatabases {
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db_id.uuid()).await }
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db_id.uuid()).await }
    fn opener(&self) -> &DatabaseOpener { &self.opener }
    fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { Some(self.membership.clone()) }
}

/// One running node. Active: its agent and serving engine run on their own tasks until [`Node::kill`].
pub struct Node {
    identity: NodeIdentity,
    me: [u8; 32],
    pool: String,
    /// The node's opening of the pool's storage domain.
    databases: Arc<DomainDatabases>,
    /// The node's opening of the domain's keyrings: what unseals a stored unit.
    keyrings: Arc<UnitKeyrings>,
    pub incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    agent: Arc<Agent>,
    heads: rtdb_cell::head_access::HeadAccess,
    server: ServerHandle,
    pgwire: std::net::SocketAddr,
    pgwire_tls: Arc<rustls::ClientConfig>,
    cancellation: CancellationToken,
    agent_task: tokio::task::AbortHandle,
    tasks: JoinSet<Result<()>>,
    keepers: MemoryKeepers,
    _standing: watch::Sender<Standing>,
}

impl Node {
    pub fn identity(&self) -> &NodeIdentity { &self.identity }

    pub fn agent(&self) -> &Arc<Agent> { &self.agent }

    pub fn head_access(&self) -> &rtdb_cell::head_access::HeadAccess { &self.heads }

    pub async fn head_evidence(&self, db: Db) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        self.read_head_evidence(db, None).await
    }

    pub async fn scoped_head_evidence(&self, db: Db, epoch: u64) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        self.read_head_evidence(db, Some(epoch)).await
    }

    async fn read_head_evidence(&self, db: Db, epoch: Option<u64>) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        let history = rtdb_cell::seal_history::StoredSealHistory::new(Arc::clone(self.databases.opener.store()), self.databases.opener.domain_name().into());
        self.heads.read(&self.pool, rtdb_cell::head_access::AdmittedDatabase::unasked(db.0), epoch, Some(&history)).await
    }

    /// The pool this node serves.
    pub fn pool(&self) -> Pool { Pool::new(self.pool.as_str()) }

    /// The key an open head names this node by.
    pub fn writer_key(&self) -> KeyDigest { self.me }

    /// `db`'s head and its version, read through this node's Logkeeper log of its own pool.
    pub async fn head_version(&self, db: Db) -> Result<(Head, HeadVersion)> {
        let versioned = self.log().database(db.0).head().await
            .map_err(|error| Anomaly::from_code(HEAD, format!("{error:?}")))?;
        Ok((versioned.value, versioned.version))
    }

    pub async fn serving_scope(&self, db: Db) -> Result<ServingScope> {
        match self.acts().read(LifecycleRead::Head { db }).await? {
            LifecycleReadAnswer::Head(Some(view)) => Ok(ServingScope {
                r#ref: ScopeRef { database_id: db, writer_epoch: view.writer_epoch },
                pool: self.pool(),
                cell: self.acts().cell().clone(),
            }),
            _ => Err(Anomaly::from_code(HEAD_2, format!("{db} has no head"))),
        }
    }

    pub async fn adapter_read_at_head(&self, db: Db, writer_epoch: u64) -> Result<u64> {
        let name = catalog_name(DatabaseId::from(db.0));
        let database = self.server.node().catalog().database(&name)?;
        let adapter = database.serving().placed();
        adapter.adapter_scope(writer_epoch, Some(self.pool.as_str())).await?;
        let (read, _) = adapter.adapter_read(Vec::new(), None, AdapterReadEvidence::None, &rtdb_domain::scope::ScopeFilter::Unrestricted, &self.cancellation, false).await?;
        adapter.adapter_scope(writer_epoch, Some(self.pool.as_str())).await?;
        Ok(read.cut.basis.position())
    }

    /// `db`'s attachment on this node.
    pub fn attached(&self, db: Db) -> Result<Arc<rtdb_session::node_runtime::Database>> {
        self.server.node().catalog().database(&catalog_name(DatabaseId::from(db.0)))
    }

    /// A read of exactly `at` with `evidence` and no query, as an adapter asks for a cut.
    pub async fn adapter_read_at(
        &self, db: Db, writer_epoch: u64, at: u64, evidence: AdapterReadEvidence,
    ) -> Result<rtdb_adapter_feeds::feeds::AdapterRows> {
        let database = self.attached(db)?;
        let adapter = database.serving().placed();
        adapter.adapter_scope(writer_epoch, Some(self.pool.as_str())).await?;
        let (read, _) = adapter.adapter_read(Vec::new(), Some(at), evidence, &rtdb_domain::scope::ScopeFilter::Unrestricted, &self.cancellation, false).await?;
        Ok(read)
    }

    /// Fences the source writer and invokes the receiving half of the pinned handoff.
    pub async fn handoff(&self, db: Db, to: &Node) -> Result<Verdict> {
        let budget = &rtdb_cell_membership::dispatch::DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_secs(30));
        let handed = self.acts().move_writer(db, budget).await?.ok_or_else(|| unexpected("handoff", &Outcome::Done))?;
        let (verdict, _) = to.agent.residency().seal_handoff(
            DatabaseId::from(db.0), logkeeper_contract::HeadVersion(handed.version), handed.last_writer,
        ).await?;
        Ok(verdict)
    }

    /// Retires the key of `segment` under `coverage` through this node's log (IDEAL §0.1).
    /// Physical release requires a separate request by the segment's pool.
    /// Refused, with nothing dropped, unless the segment is fenced, its database no longer needs it, and the public
    /// head names `coverage`, whose root `cell` stores, with `through >= E(segment)`.
    pub async fn drop_segment(&self, cell: &Cell, segment: &SegmentRef, coverage: &Checkpoint) -> WriteResult<()> {
        let store = cell.objects();
        let roots = rtdb_fold_persisted::durable_roots::StoredRoots(store.as_ref());
        let log = self.log().database(log_address::database_id(segment.log_ref().log));
        let root = rtdb_log::ProvenRoot::of_checkpoint(&roots, coverage).await?;
        let named = log.name_checkpoint(coverage, &root).await?;
        log.drop_segment_fixture(segment, &named).await
    }

    /// Reads `segment` from `from` through this node's log, as a reader of its records does.
    pub async fn read_segment(&self, segment: &SegmentRef, from: Lsn) -> ReadResult<()> {
        self.log().segments().read(segment, from, 1).await.map(|_| ())
    }

    /// Forces a root of `db` whose checkpoint covers the head, and returns that checkpoint's `through`. The served
    /// writer exposes no flush to the harness, so this parks `db`: the park cuts a root exact at the recovered end, drops
    /// every segment that root covers, and seals the head on its checkpoint.
    pub async fn checkpoint(&self, db: Db) -> Result<Lsn> {
        self.park(db).await?;
        match self.head_version(db).await?.0 {
            Head::Sealed { cut, .. } => Ok(cut.through),
            other => Err(Anomaly::from_code(CHECKPOINT, format!("the park left {other:?}"))),
        }
    }

    /// One fresh read of `docs` on this node, through the reader rule: the cut it answered at, `_id → v` of the rows
    /// `ids` names, and how many rows `docs` holds, all as of that cut and from the one view. A node that cannot
    /// confirm it covers every commit refuses (`NOT_HELD`).
    pub async fn fresh_read(&self, db: Db, ids: &[i64]) -> Result<(Lsn, BTreeMap<i64, String>, u64)> {
        let database = self.server.node().catalog().database(&catalog_name(DatabaseId::from(db.0)))?;
        let driver = database.serving();
        let files = driver.placed().files();
        let read = driver.query().admit(ReadSelector::linearizable(), self.server.node().now(), &CancellationToken::new()).await?;
        let cut = read.cut();
        let capture = read.into_admitted().open(&[docs()], std::sync::Arc::clone(files.engine_files())).await?;
        let ids = ids.iter().copied().map(EntityId::Integer).collect::<Vec<_>>();
        let (rows, total) = visible_rows::visible_rows(capture.read(), cut, files.engine_files(), &docs(), &ids).await?;
        let rows = rows.into_iter().map(|(id, row)| match (id, row.get("v")) {
            (EntityId::Integer(id), Some(Value::Utf8(v))) => Ok((id, v.clone())),
            (id, _) => Err(Anomaly::from_code(ROW, format!("{id:?}: {row:?}"))),
        }).collect::<Result<_>>()?;
        Ok((Lsn(cut.basis.position()), rows, total))
    }

    /// Adds `purpose` to `db`'s due report in this node's pool so [`Self::fire_due`] can fire it.
    pub async fn arm_due_purpose(&self, db: Db, purpose: DuePurpose) -> Result<()> {
        let records = self.registers().control_records();
        let pool = self.pool();
        let key = records.due_report_key(&pool, db)?;
        let reg = records.due_reports();
        let existing = reg.read(&key).await?;
        let (position, mut set) = match existing.as_ref() {
            Some(tagged) => (
                ReportPosition::sealed(
                    tagged.value.position.head_version,
                    rtdb_value::coord::Lsn(tagged.value.position.sealed_lsn().unwrap_or_default().0.saturating_add(1)),
                ),
                tagged.value.set.clone(),
            ),
            None => (ReportPosition::sealed(1, rtdb_value::coord::Lsn(1)), DueSet::empty()),
        };
        if !set.entries.contains(&purpose) {
            set.entries.push(purpose);
        }
        let record = DueReportRecord { position, set };
        let _ = reg.cas(rtdb_store::register::Expected::at(&key, existing.as_ref().map(|t| &t.tag))?, &record).await?;
        Ok(())
    }

    /// Fires every matching due purpose across this node's pool once, clearing settled purposes from their report.
    pub async fn fire_due(&self, matches: impl Fn(&DuePurpose) -> bool) -> Result<Vec<Db>> {
        let runner = self.agent.due_runner();
        let pool = self.pool();
        let records = self.registers().control_records();
        let prefix = ControlFamily::DueReport.prefix(pool.as_str(), &[])?;
        let reg = records.due_reports();
        let mut settled = Vec::new();
        for raw in records.store().list_all(prefix.as_str()).await? {
            let Some(db_part) = raw.rsplit('/').next() else { continue };
            let Ok(uuid) = uuid::Uuid::parse_str(db_part) else { continue };
            let db = Db(uuid);
            let key = records.due_report_key(&pool, db)?;
            let Some(tagged) = reg.read(&key).await? else { continue };
            let matching: Vec<DuePurpose> = tagged.value.set.entries.iter().filter(|p| matches(p)).cloned().collect();
            if matching.is_empty() {
                continue;
            }
            let mut remaining = tagged.value.set.clone();
            let mut changed = false;
            for purpose in &matching {
                match runner.fire_purpose(db, purpose).await? {
                    FireOutcome::Done | FireOutcome::Superseded | FireOutcome::HandedOver => {
                        remaining.entries.retain(|entry| entry != purpose);
                        changed = true;
                    }
                    FireOutcome::NotYet
                    | FireOutcome::Later { .. }
                    | FireOutcome::Deferred
                    | FireOutcome::Rerouted
                    | FireOutcome::GivenBack
                    | FireOutcome::Failed { .. }
                    | FireOutcome::NotHandedOver { .. } => {}
                }
            }
            if changed {
                let updated = DueReportRecord {
                    position: ReportPosition::sealed(
                        tagged.value.position.head_version,
                        rtdb_value::coord::Lsn(tagged.value.position.sealed_lsn().unwrap_or_default().0.saturating_add(1)),
                    ),
                    set: remaining.clone(),
                };
                let _ = reg.cas(rtdb_store::register::Expected::held(&tagged.tag), &updated).await?;
                if !remaining.entries.iter().any(&matches) {
                    settled.push(db);
                }
            }
        }
        Ok(settled)
    }

    /// Fires every `PinExpiry` purpose of this node's pool once, whatever time the node's clock says: the executor
    /// judges expiry by witnessed time. Returns the databases whose `PinExpiry` settled.
    pub async fn pin_expiry(&self) -> Result<Vec<Db>> {
        self.fire_due(|p| matches!(p, DuePurpose::PinExpiry { .. })).await
    }

    /// Fires every `Dispose` purpose of this node's pool once. Returns the databases whose disposal settled.
    pub async fn dispose_due(&self) -> Result<Vec<Db>> {
        self.fire_due(|p| matches!(p, DuePurpose::Dispose { .. })).await
    }

    /// The passive lifecycle executor on this node.


    pub fn acts(&self) -> &Arc<LifecycleActs> { self.agent.acts() }

    /// The writer-bound head authority on this node.
    pub fn seats(&self) -> &Arc<Seats> { self.agent.seats() }

    /// This node's Logkeeper log for its own pool.
    pub fn log(&self) -> &PoolLog { self.agent.seats().pool_log() }

    /// This node's part in emptying its own pool's keepers, which the host runs on a timer.
    pub fn keeper_releases(&self) -> rtdb_cell_custody::keeper_releases::KeeperReleases {
        rtdb_cell_custody::keeper_releases::KeeperReleases::new(
            rtdb_store::register::Cell::new(CELL), self.pool(), self.log().clone(), Arc::clone(self.storage().store()),
            self.registers().control_records(),
        )
    }

    /// This node's registers handle.
    pub fn registers(&self) -> &DueStore { self.agent.seats().registers() }

    pub fn storage(&self) -> &DatabaseOpener { &self.databases.opener }

    /// The node's collection of the pool's storage domain.
    pub fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.databases.collection }

    pub fn keyrings(&self) -> &Arc<UnitKeyrings> { &self.keyrings }

    /// Creates the database `name`, born parked.
    /// Forks `parent` at `cut_position` (or its current head when `None`) into `child_name`.
    pub async fn fork(
        &self,
        parent: Db,
        child_name: &str,
        cut_position: Option<u64>,
        filter: Option<rtdb_history::fork_scope::ForkScopeFilter>,
    ) -> Result<(Db, Vec<u8>)> {
        let cut = match (cut_position, self.seats().held(parent)) {
            (Some(position), _) => position,
            (None, Some(seat)) => seat.maintenance().applied_head().await?.applied_version().0,
            (None, None) => {
                let (_, version) = self.head_version(parent).await?;
                self.acts().heads().restore_frontier(parent, version).await?.version.0
            }
        };
        let child = Db(uuid::Uuid::new_v4());
        let name = DatabaseName::parse(child_name)?;
        match self.acts().fork(parent, child, &name, cut, filter, None, None).await? {
            LifecycleOutcome::Forked { child, birth_bytes, .. } => Ok((child, birth_bytes)),
            other => Err(Anomaly::from_code(FORK, format!("fork answered {other:?}"))),
        }
    }

    /// Forks `parent` as of `as_of_micros` into `child_name`.
    pub async fn fork_as_of(&self, parent: Db, child_name: &str, as_of_micros: i64) -> Result<(Db, Vec<u8>)> {
        let (_, cut) = self.seats().resolve_restore_time(parent, as_of_micros).await?;
        self.fork(parent, child_name, Some(cut.position), None).await
    }

    /// Drops `db` bound to `name`.
    pub async fn drop_db(&self, db: Db, name: &str) -> Result<LifecycleOutcome> {
        let db_name = DatabaseName::parse(name)?;
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
        self.acts().drop_database(db, &db_name, record, DropScope::Ordinary, None).await
    }

    /// The last commit of `db`, as its recorded head says it.
    pub async fn last_commit(&self, db: Db) -> Result<u64> {
        let (_, version) = self.head_version(db).await?;
        Ok(self.acts().heads().restore_frontier(db, version).await?.last_commit.0)
    }

    /// Restores `db` in place to `target_position`, by an operator that saw every commit.
    pub async fn restore(&self, db: Db, target_position: u64, retry: Option<[u8; 32]>) -> Result<Option<RestoreReceipt>> {
        let last_commit = self.last_commit(db).await?;
        self.restore_seen(db, target_position, retry, last_commit).await
    }

    /// [`Self::restore`] by an operator that saw the commits through `last_commit`.
    pub async fn restore_seen(
        &self, db: Db, target_position: u64, retry: Option<[u8; 32]>, last_commit: u64,
    ) -> Result<Option<RestoreReceipt>> {
        let digest = retry.unwrap_or_else(|| {
            let mut d = [0u8; 32];
            d[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
            d
        });
        match self.acts().restore(db, RestoreOrder {
            target: TerminalCut { position: target_position, time_micros: None },
            statement: RestoreStatement { restored: db, basis: RestoreBasis::Standalone { last_commit } },
            sender: rtdb_cell_registers::standing::SuspensionParty::operator("operator"),
            keep_as: None, window: None, retry_digest: digest, custody_edep: None,
        }).await? {
            LifecycleOutcome::Restored { receipt, .. } => Ok(receipt.map(|r| *r)),
            other => Err(Anomaly::from_code(RESTORE, format!("restore answered {other:?}"))),
        }
    }

    /// Declares `db` (named `name`) lost with `successor` and `evidence`.
    pub async fn declare_lost(
        &self,
        db: Db,
        name: &str,
        successor: Db,
        evidence: LossEvidence,
    ) -> Result<LifecycleOutcome> {
        let db_name = DatabaseName::parse(name)?;
        let (version, _, _) = self.acts().heads().read_standing(db).await?;
        self.acts()
            .declare_lost(
                db,
                &db_name,
                (db_name.clone(), successor),
                version,
                rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
                evidence,
                rtdb_cell_registers::records::LossStated {
                    stated_by: "operator.e2e.alice".into(),
                    stated_at_millis: 1_000,
                },
                None,
            )
            .await
    }

    /// Suspends `db` under `identity`.
    pub async fn suspend(&self, db: Db, identity: SuspensionId) -> Result<LifecycleOutcome> {
        self.acts().suspend(db, identity).await
    }

    /// What a session for `db` is told when it reaches this node: the relay's wake verdict, which wakes a parked
    /// database, fails over one whose writer is silent, and otherwise redirects.
    pub async fn wake(&self, db: Db) -> Result<Verdict> {
        let (verdict, _) = self.agent.residency().wake(DatabaseId::from(db.0), WakeKind::Demand).await?;
        Ok(verdict)
    }

    /// Wakes `db` here and opens a pgwire session on it, as a splice through ingress would.
    pub async fn session(&self, db: Db) -> Result<Session> {
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        Session::connect(self.pgwire, Arc::clone(&self.pgwire_tls), &catalog_name(db_id), hold).await
    }

    /// Puts `rows` into `docs` as one transaction through `rtdb.v1.Transact`'s serving call, once `db` is awake
    /// here. Returns once the write is acknowledged.
    pub async fn put(&self, db: Db, rows: &[(i64, &str)]) -> Result<()> {
        self.put_keyed(db, rows, uuid::Uuid::new_v4().into_bytes()).await
    }

    /// [`Node::put`], answering the position the write committed at and its system time in microseconds.
    pub async fn put_recorded(&self, db: Db, rows: &[(i64, &str)]) -> Result<(u64, i64)> {
        let receipt = self.transact(db, put_op(rows), uuid::Uuid::new_v4().into_bytes()).await?;
        Ok((receipt.basis.position(), receipt.system_time.0))
    }

    /// [`Node::put`] on the serving region this node already holds: no wake, and so no read of the head.
    pub async fn put_held(&self, db: Db, rows: &[(i64, &str)]) -> Result<()> {
        self.transact_on(&catalog_name(DatabaseId::from(db.0)), put_op(rows), uuid::Uuid::new_v4().into_bytes(), Vec::new()).await.map(drop)
    }

    /// [`Node::put`] under the idempotency key `key`, as a client retrying one write sends it.
    pub async fn put_keyed(&self, db: Db, rows: &[(i64, &str)], key: [u8; 16]) -> Result<()> {
        self.transact(db, put_op(rows), key).await.map(drop)
    }

    /// Writes the typed rows the filtered fork cases select by place and id.
    pub async fn put_fork_docs(&self, db: Db, rows: &[(&[u8], &[u8], &str)], define: bool) -> Result<()> {
        self.put_typed_docs(db, rows, define, None).await
    }

    /// Writes one row of a new typed table, which expires at `expires` in microseconds.
    pub async fn put_expiring_doc(&self, db: Db, expires: i64) -> Result<()> {
        self.put_typed_docs(db, &[(b"place", b"id", "expires")], true, Some(expires)).await
    }

    async fn put_typed_docs(&self, db: Db, rows: &[(&[u8], &[u8], &str)], define: bool, expires: Option<i64>) -> Result<()> {
        use rtdb_typed_model::{
            model::{ColumnDef, ColumnType, TableDef, TableName, Value},
            submit::{Evidence, Instant, Mutation, PutRow, Submit, Term},
        };
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let _hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        let seat = self.agent.seats().held(db).ok_or_else(|| Anomaly::from_code(NOT_LOCAL, "The fork fixture has no local writer"))?;
        let handle = seat.handle();
        let table = TableName::new("app", "fork_docs").expect("a typed fixture table");
        let declaration = define.then(|| Mutation::Define(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "v".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: expires.is_some(), place_by: None,
        }));
        let writes = rows.iter().map(|&(place, id, text)| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                id: id.to_vec(), place: place.to_vec(), units: Default::default(),
                valid_from: None, valid_to: None, expires: expires.map(Instant::At),
                columns: [("v".into(), Term::Value(Value::Utf8(text.into())))].into(),
            },
        });
        let receipt = handle.adapter_submit(handle.adapter_writer().await?.epoch, [7; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(), guards: vec![],
            ops: declaration.into_iter().chain(writes).collect(), within: None,
        }, None, rtdb_domain::scope::DecisionScope::unrestricted()).await?.0;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the fork fixture rows apply: {:?}", receipt.adapter);
        Ok(())
    }

    /// Adds to one owner counter of `db`, whose window stays open for the whole test.
    pub async fn add_owner_counter(&self, db: Db) -> Result<()> {
        use rtdb_typed_model::{fence::FenceActor, owner_counter::{Add, Key}, submit::{Evidence, Mutation, Submit}};
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let _hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        let seat = self.agent.seats().held(db).ok_or_else(|| Anomaly::from_code(NOT_LOCAL, "The counter fixture has no local writer"))?;
        let handle = seat.handle();
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(), guards: vec![],
            ops: vec![Mutation::AddOwnerCounter(Add {
                key: Key { window_end_micros: 1 << 60, scope: b"meter".to_vec() }, close_at_micros: (1 << 60) + 1, amount: 7,
            })],
            within: None,
        };
        let options = rtdb_tx_contract::adapter::AdapterSubmitOptions { fence_actor: Some(FenceActor::new([7; 32])), ..Default::default() };
        let receipt = handle.adapter_submit_ordered(
            handle.adapter_writer().await?.epoch, [7; 32], submit, None, rtdb_domain::scope::DecisionScope::unrestricted(),
            Default::default(), None, options, Default::default(), None, None, None,
        ).await?.0;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the counter applies: {:?}", receipt.adapter);
        Ok(())
    }

    /// Erases the `docs` entities `ids`, every version of them, as one transaction.
    pub async fn erase(&self, db: Db, ids: &[i64]) -> Result<()> {
        pass_writes().await;
        self.transact(db, RowEffect::Erase { table: docs(), ids: ids.iter().copied().map(EntityId::Integer).collect(), permit_digest: None },
            uuid::Uuid::new_v4().into_bytes()).await.map(drop)
    }

    /// One erase-only submit as pool ingress sends it (data-api's adapter exchange, 8638548935): a serving writer is
    /// asked first, and asked again for erasure when the database answers `rtdb/suspended`; the unit erasure runs
    /// on the writer reached, held in use for it.
    pub async fn erase_through_ingress(&self, db: Db, unit: Vec<u8>) -> Result<()> {
        use rtdb_cell::agent::mover::{AdapterOrigin, AdapterWriter};
        use rtdb_typed_model::submit::{EraseUnits, Evidence, Mutation, Submit};
        let db_id = DatabaseId::from(db.0);
        let client = || AdapterOrigin::Client { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None };
        let mover = self.agent.mover();
        let target = match mover.adapter_writer(db_id, client(), Some(WakeKind::Demand)).await {
            Err(error) if error.code.name == rtdb_value::error::SUSPENDED => mover.adapter_writer(db_id, client(), Some(WakeKind::Erasure)).await?,
            other => other?,
        };
        let AdapterWriter::Local { catalog, hold } = target else {
            return Err(Anomaly::from_code(NOT_LOCAL, "The erase's writer is on another node"));
        };
        let database = self.server.node().catalog().database(&catalog)?;
        let writer = database.serving().placed();
        let bound = writer.adapter_submit_writer().await?;
        pass_writes().await;
        let (receipt, _) = writer.adapter_submit(bound.epoch, [7; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(),
            guards: vec![],
            ops: vec![Mutation::Erase(EraseUnits { units: [unit].into(), permit: [8; 32], requested_at: None })],

            within: None,
        }, None, rtdb_domain::scope::DecisionScope::unrestricted(),
        &CancellationToken::new()).await?;
        drop(hold);
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the typed erasure applies");
        Ok(())
    }

    async fn transact(&self, db: Db, op: impl Into<Effects>, key: [u8; 16]) -> Result<Receipt> {
        self.transact_requiring(db, op, key, Vec::new()).await
    }

    async fn transact_requiring(&self, db: Db, op: impl Into<Effects>, key: [u8; 16], require: Vec<String>) -> Result<Receipt> {
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        let result = self.transact_on(&catalog_name(db_id), op, key, require).await;
        drop(hold);
        result
    }

    async fn transact_on(&self, catalog: &str, op: impl Into<Effects>, key: [u8; 16], require: Vec<String>) -> Result<Receipt> {
        let database = self.server.node().catalog().database(catalog)?;
        let writer = database.serving().write();
        let request = GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual(key).unwrap(),
            require,
            window: Window::default(),
            guards: vec![],
            then: op.into(), otherwise: Effects::default(),
            requires: vec![],
        };
        writer.transact(request.into(), &CancellationToken::new()).await
    }

    /// Declares the search index `name` over `docs.v`.
    pub async fn declare_search(&self, db: Db, name: &str) -> Result<()> {
        let spec = rtdb_text::spec::SearchSpec::named("english_stop", true)?.encode();
        let op = CatalogEffect::Declare {
            table: docs(),
            change: Declaration::SideIndex(rtdb_tx::transact::SideIndexDeclaration {
                prepare: None,
                name: name.into(),
                kind: KindId::literal("search"),
                columns: vec!["v".into()],
                partition_columns: Vec::new(),
                spec,
            }),
        };
        self.transact_requiring(db, op, uuid::Uuid::new_v4().into_bytes(), vec![RANKED_INDEX_DECLARATIONS.into()]).await.map(drop)
    }

    /// Waits until a root of `db` newer than `after` is in storage, and returns its `through`: the newest durable root.
    pub async fn root_past(&self, db: Db, after: Lsn) -> Result<Lsn> {
        for _ in 0..200 {
            if let Some(root) = self.databases.opener.newest_root(db.0).await? && root.through > after {
                return Ok(root.through);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(Anomaly::from_code(NO_ROOT, format!("No root of {db} past {after:?} within 10s")))
    }

    /// Counts persisted tries with signed coverage for the declared search index.
    pub async fn search_files(&self, db: Db, name: &str) -> Result<usize> {
        use rtdb_fold_persisted::index::{FileSection, file_section, sql};
        let database = self.server.node().catalog().database(&catalog_name(DatabaseId::from(db.0)))?;
        let driver = database.serving();
        let read = driver.query().admit(ReadSelector::linearizable(), self.server.node().now(), &CancellationToken::new()).await?;
        let table = docs();
        let capture = read.into_admitted().open(std::slice::from_ref(&table), Arc::clone(driver.placed().files().engine_files())).await?;
        let read = capture.read();
        let head = read.head();
        let definition = head.meta.definition_at(&table, head.cut().system_time).expect("docs is defined");
        let index = definition.side_indexes.get(name).expect("the search index is declared");
        let targets = sql::targets(index, definition.generation)?;
        let key = &targets.first().expect("the search index has a signed section").key;
        Ok(read.snapshot().trie_entries(&table)?.into_iter()
            .filter(|trie| matches!(file_section(trie, key), FileSection::Advertised(_)))
            .count())
    }

    /// Parks `db` if this node writes it.
    pub async fn park(&self, db: Db) -> Result<()> {
        self.acts().park(db).await.map(drop)
    }

    /// The process dies: the keepers stop hearing from it, its agent stops renewing its member record and its
    /// listeners close. Nothing is released.
    pub async fn kill(mut self) {
        for member in self.keepers.members() {
            self.keepers.cut(self.me, member.keeper, true);
        }
        // Graceful agent cancellation withdraws membership. A crash leaves the current record to expire.
        self.agent_task.abort();
        self.cancellation.cancel();
        self.server.shutdown();
        while self.tasks.join_next().await.is_some() {}
    }
}

fn docs() -> TableRef { TableRef::new("public", "docs") }

fn unexpected(act: &str, outcome: &Outcome) -> Anomaly {
    Anomaly::from_code(OUTCOME, format!("{act} answered {outcome:?}"))
}

/// The members of `db`'s current segment, by keeper id.
pub async fn segment_members(log: &PoolLog, db: Db) -> Result<Vec<KeeperId>> {
    let head = log.database(db.0).head().await
        .map_err(|error| Anomaly::from_code(HEAD, format!("{error:?}")))?;
    let segment = head.value.segment().ok_or_else(|| Anomaly::from_code(HEAD, "The database is not awake"))?;
    Ok(segment.members().iter().map(|member| member.keeper).collect())
}

/// One pgwire session.
pub struct Session {
    client: tokio_postgres::Client,
    connection: tokio::task::JoinHandle<()>,
    _hold: InUse,
}

impl Session {
    async fn connect(address: std::net::SocketAddr, tls: Arc<rustls::ClientConfig>, database: &str, hold: InUse) -> Result<Self> {
        let timeout = Duration::from_secs(10);
        let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
        let stream = network.dial(&address.into(), timeout).await?;
        // Direct TLS, as a node's client front accepts it, before sending credentials.
        let stream = stream.secure_client(PGWIRE_TLS_NAME.try_into().expect("the fixture DNS name"), tls, timeout).await?;
        let mut config = tokio_postgres::Config::new();
        config.dbname(database).user(rtdb_auth::ROOT_USERNAME).password(PGWIRE_PASSWORD)
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        let (client, connection) = config.connect_raw(stream, tokio_postgres::NoTls).await
            .map_err(|error| {
                let message = error.as_db_error().map_or_else(|| error.to_string(), |refusal| refusal.message().to_owned());
                Anomaly::from_code(PGWIRE_CONNECT_2, message)
            })?;
        let connection = tokio::spawn(async move { let _ = connection.await; });
        Ok(Self { client, connection, _hold: hold })
    }

    /// Runs `sql`, one or more statements, in the simple protocol.
    pub async fn execute(&self, sql: &str) -> Result<()> {
        self.client.batch_execute(sql).await.map_err(pg_error)
    }

    /// The rows `sql` answers, each column as text (`None` for null).
    pub async fn rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let messages = self.client.simple_query(sql).await.map_err(pg_error)?;
        Ok(messages.into_iter().filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some((0..row.len()).map(|i| row.get(i).map(str::to_owned)).collect()),
            _ => None,
        }).collect())
    }

    /// Prepares `sql` in the extended protocol, to be executed later by [`Session::run`].
    pub async fn prepare(&self, sql: &str) -> Result<Prepared> {
        self.client.prepare(sql).await.map(Prepared).map_err(pg_error)
    }

    /// Executes `prepared` with no parameters, answering how many rows it returned.
    pub async fn run(&self, prepared: &Prepared) -> Result<usize> {
        Ok(self.client.query(&prepared.0, &[]).await.map_err(pg_error)?.len())
    }

    /// How many system-time versions of the `docs` row `id` there are.
    pub async fn versions(&self, id: i64) -> Result<usize> {
        Ok(self.rows(&format!("SELECT _system_from FROM docs FOR ALL SYSTEM_TIME WHERE _id = {id}")).await?.len())
    }

    /// `_id → v` of `docs`, as of `system_time` when given.
    pub async fn docs(&self, system_time: Option<i64>) -> Result<BTreeMap<i64, String>> {
        let clause = system_time.map_or(String::new(), |micros| format!(" FOR SYSTEM_TIME AS OF TIMESTAMP '{}'", rfc3339(micros)));
        let rows = self.rows(&format!("SELECT _id, v FROM docs{clause} ORDER BY _id")).await?;
        rows.into_iter().map(|row| {
            let id = row.first().cloned().flatten().and_then(|id| id.parse().ok())
                .ok_or_else(|| Anomaly::from_code(ROW, format!("{row:?}")))?;
            Ok((id, row.get(1).cloned().flatten().unwrap_or_default()))
        }).collect()
    }
}

/// A statement a [`Session`] prepared.
pub struct Prepared(tokio_postgres::Statement);

impl Drop for Session {
    fn drop(&mut self) { self.connection.abort(); }
}

fn pg_error(error: tokio_postgres::Error) -> Anomaly {
    let message = match error.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => error.to_string(),
    };
    Anomaly::from_code(SQL_2, message)
}

pub fn rfc3339(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros).expect("a valid instant").to_rfc3339()
}

/// A fresh 32-byte nonce.

/// The wall clock in microseconds: the clock the databases stamp system time with.
pub fn now_micros() -> i64 { chrono::Utc::now().timestamp_micros() }

/// Waits until every write sent so far lies in the past for the keepers, whose clocks run with the host's, so that an erase sent
/// next has its stamp.
pub async fn pass_writes() { tokio::time::sleep(Duration::from_millis(1_500)).await; }

/// `rows` put into `docs` as one operation.
fn put_op(rows: &[(i64, &str)]) -> RowEffect {
    put_entities(rows.iter().map(|(id, value)| (EntityId::Integer(*id), *value)))
}

fn put_entities<'a>(rows: impl IntoIterator<Item = (EntityId, &'a str)>) -> RowEffect {
    let rows = rows.into_iter().map(|(id, value)| Row {
        id,
        valid: None,
        cells: StructFields::from([("v".into(), TxCell::Value(Value::Utf8(value.into())))]),
    }).collect();
    RowEffect::Put { table: docs(), rows, if_absent: false }
}

/// A system time strictly between the writes before and after it.
pub async fn cut() -> i64 {
    tokio::time::sleep(Duration::from_millis(20)).await;
    let at = now_micros();
    tokio::time::sleep(Duration::from_millis(20)).await;
    at
}
