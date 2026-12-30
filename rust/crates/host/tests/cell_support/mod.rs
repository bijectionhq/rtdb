//! RTDB Multi on Logkeeper, end to end in one process.
//!
//! A [`Cell`] is everything a cell's nodes share:
//! - the in-process log cluster ([`LogCluster`]), six keepers of it over three zones;
//! - the registers (`route/`, `name/`, `member/`, `masking-mark/`, `due/`, the standing of each database), in memory;
//! - the storage domain's objects, in one in-memory object store standing in for S3;
//! - the domain's key media (the key service, the key home and a local KMS key) as key files in a temporary directory.
//!
//! A [`Node`] is one `rtdb node` process as `rtdb_host::process::start_node` assembles it, minus the peer
//! listener and ingress: the serving engine with its pgwire listener, the agent over the cell's log tier, and its own
//! storage domain opened over the cell's shared media. Tests reach databases through the agent's lifecycle (the
//! control process's acts), write through the serving driver `rtdb.v1.Transact` calls (SQL DML is refused on a multi
//! database), and read through pgwire on the node that writes them.

use rtdb_unit_store::{nvme_cache::NvmeCache, unit_store::UnitStore};
const CHECKPOINT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/checkpoint", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const CREATE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/create", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const FORK: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/fork", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const HEAD_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/head", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));
const KEY_HOME: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/key-home", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const MOVE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/move", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const NOT_ACCEPTED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/not-accepted", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const NOT_LOCAL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/not-local", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const NO_ROOT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/no-root", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const OUTCOME: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/outcome", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const PGWIRE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/pgwire", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const PGWIRE_CONNECT_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/pgwire-connect", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));
const RESTORE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/restore", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const ROW: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/row", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const SQL_2: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.e2e/sql", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));

mod visible_rows;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_budget::memory::MemoryBudget;
use rtdb_writer::{DatabaseOpener, DatabaseSettings, OpenerParts, WriterHandle};
use rtdb_erasure::ByReachability;
use rtdb_store::register::{Db, Pool};
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_history::attachment::due::{DuePurpose, DueSet, ReportPosition};
use rtdb_cell::maintenance::due_runner::FireOutcome;
use rtdb_identity::local::LocalAuthority;
use rtdb_identity::{IdentityPort, NodeIdentity, Standing};
use rtdb_identity_records::{PoolAddress, NodeSubject};
use rtdb_domain::placement::{PoolId, Scope};
use rtdb_cell::agent::admission::AdmissionOptions;
use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, residency::{InUse, WakeKind}};
use rtdb_cell_custody::pools::PoolCustody;
use rtdb_cell_registers::pool_logs::PoolLogs;
use rtdb_cell::decide::LossEvidence;
use rtdb_cell::observed::{LogPlace, Observed};
use rtdb_domain::time::TimeWindow;
use rtdb_host::memory::LogCluster;
use rtdb_cell_records::outcome::Outcome;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell::lifecycle::acts::{LifecycleActs, RestoreOrder};
use rtdb_cell::lifecycle::desk::{ActDispatcher, CallerScope, DropScope, LifecycleAct, LifecycleDesk, LifecycleRead, LifecycleReadAnswer, LifecycleRequest};
use rtdb_cell::lifecycle::seats::Seats;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_cell_records::records::ControlFamily;
use rtdb_store::register::ScopeRef;
use rtdb_cell_registers::records::{
    DropRecord, DueReportRecord, LifecycleOutcome, RestoreBasis, RestoreReceipt, RestoreStatement,
    ServingScope,
};
use rtdb_cell_registers::standing::{ReceiptKey, SuspensionId};
use rtdb_cell::databases::catalog_name;
use rtdb_cell::peer::{self, Verdict, node::NodeHandler, pool_dues::{AskedWindows, PeerPoolDues}};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, TerminalCut};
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
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}};
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_tx_contract::transaction_api::RANKED_INDEX_DECLARATIONS;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub const CELL: &str = "cell";
pub const POOL: &str = "pool";
/// The cell's second pool, for moves and scope checks.
pub const OTHER_POOL: &str = "q";
pub const DOMAIN: &str = "e2e";

/// How a node is started, beyond what every node of the cell shares.
#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// The pool the node's certificate names, and so the pool it serves.
    pub pool: String,
    /// The node's admission budgets and paces.
    pub admission: AdmissionOptions,
    /// How long the node's writers keep one generation of a log before they roll it. `None` is the backend's own bound.
    pub generation_lifetime: Option<Duration>,
    /// The writer tick's step (`AgentOptions::reseal_every`); 250 ms by default.
    pub writer_tick: Option<Duration>,
    /// The least time between a writer's job passes (`AgentOptions::job_every`); 30 s by default.
    pub job_every: Option<Duration>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { pool: POOL.into(), admission: AdmissionOptions::default(), generation_lifetime: None, writer_tick: None, job_every: None }
    }
}

/// The code of a session the node refused to open, as one does while a roll reopens the database on a fresh
/// writer.
pub const PGWIRE_CONNECT: &str = "rtdb.e2e/pgwire-connect";
const PGWIRE_PASSWORD: &str = "cell-test-password";
const PGWIRE_TLS_NAME: &str = "localhost";

/// How long a writer is silent before the keepers let another one take its log.
pub const Q: Duration = Duration::from_millis(1000);

/// How long a node's member record outlives its last renewal: a killed node stops counting as alive after this.
pub const MEMBER_TTL: Duration = Duration::from_secs(2);

const ALLOCATION_LIMIT: usize = 512 << 20;

/// What a cell's nodes share. Passive: nodes act on it, it acts on nothing.
pub struct Cell {
    logs: LogCluster,
    registers: DueStore,
    register_store: rtdb_store::register::RegisterStore,
    control: tokio::sync::OnceCell<TestControl>,
    authority: Arc<LocalAuthority>,
    /// The storage domain's provider leaf: the S3 bucket every node of the pool opens.
    objects: Arc<rtdb_blob::memory::MemoryBlobStore>,
    /// The domain's key media as `domainStorage.keyService.files` lays them out: the key service's two media, the key
    /// home's two key buckets and its local KMS key, and the native node's lineage store.
    key_files: tempdir::Dir,
    /// How far every keeper's clock has been moved ahead ([`Cell::advance_witness`]), µs.
    witness_ahead: std::sync::Mutex<i64>,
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
    audience: rtdb_domain::tenant::DatabaseAudience,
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
    pub fn new() -> Self {
        let register_store = rtdb_store::register::RegisterStore::in_memory();
        Self {
            logs: LogCluster::new(CELL, DOMAIN, &rtdb_effects::system::effects()).expect("the log cluster of a test cell"),
            registers: DueStore::new(register_store.space().clone()),
            register_store,
            control: tokio::sync::OnceCell::new(),
            authority: LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).expect("a fake cell CA"),
            objects: rtdb_blob::memory::MemoryBlobStore::new("objects"),
            key_files: tempdir::Dir::new(),
            witness_ahead: std::sync::Mutex::new(0),
        }
    }

    /// The cell's log cluster, and the faults that a test puts on it.
    pub fn logs(&self) -> &LogCluster { &self.logs }

    /// The directory the domain's key media live under.
    pub fn key_files(&self) -> &std::path::Path { &self.key_files.0 }

    pub fn register_store(&self) -> &rtdb_store::register::RegisterStore { &self.register_store }

    /// The storage domain's objects as S3 holds them, by the keys the domain names them with: listed, and read where
    /// they are plaintext, under keyrings of their own that open no unit of the domain.
    pub fn objects(&self) -> Arc<UnitStore> {
        Arc::new(self.open_objects(rtdb_keys::memory::boot_clock_keyrings()).0)
    }

    /// Writes `bytes` at `key` past every unit store, over what is there.
    pub async fn plant(&self, key: &rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        if let rtdb_blob::CreateOutcome::Occupied = self.objects.create(&stored, bytes.clone()).await.unwrap() {
            let current = self.objects.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
            assert!(matches!(self.objects.replace(&stored, &current.tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
        }
    }

    /// Deletes `key` past the domain's retirement, as an object that the provider lost.
    pub async fn lose(&self, key: &rtdb_unit_contract::key::ObjectKey) {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_contract::unit_name::stored_key(key).unwrap();
        let current = self.objects.head(&stored, &rtdb_blob::ReadContext::foreground()).await.unwrap();
        assert!(self.objects.delete_tagged(&stored, &current.tag).await.unwrap().is_deleted(), "{key} is lost");
    }

    /// Reads the provider bytes of a domain object without opening any unit keys.
    pub async fn stored_object(&self, key: &rtdb_unit_contract::key::ObjectKey) -> rtdb_unit_contract::error::Result<bytes::Bytes> {
        use rtdb_blob::BlobStore as _;
        let stored = rtdb_unit_contract::unit_name::stored_key(key)?;
        self.objects.read(&stored, None, &rtdb_blob::ReadContext::foreground()).await
    }

    /// A bucket of its own holding the units S3 holds now, as their sealed bytes, and their keys: a backup taken now.
    pub async fn backup_units(&self) -> (Arc<rtdb_blob::memory::MemoryBlobStore>, Vec<rtdb_unit_contract::key::ObjectKey>) {
        use rtdb_blob::BlobStore as _;
        let backup = rtdb_blob::memory::MemoryBlobStore::new("backup");
        let mut units = Vec::new();
        for object in self.objects().list(None).await.unwrap() {
            if rtdb_unit_contract::unit_name::is_unit(&object.key) {
                let stored = rtdb_unit_contract::unit_name::stored_key(&object.key).unwrap();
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
        let (opened, retirement) = self.objects.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root())
            .expect("a memory leaf opens at its root");
        let (units, spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(&std::env::temp_dir(),
            opened, keyrings, rtdb_unit_store::unit_store::PlaintextTier::Off,
        ).expect("a unit store opens over the leaf");
        (units, spaces, retirement)
    }

    async fn start_control(&self) -> Result<TestControl> {
        let pool = Pool::new(rtdb_identity_records::CONTROL_POOL);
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
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: Duration::from_secs(60), modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }) };
        let providers = Providers::Control(ControlProviders {
            effects,
            identity,
            certification: Certification::Fixed(certification),
            registers: self.register_store.space().clone(),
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
        use rtdb_domain::{names::CellName, tenant::DatabaseAudience};

        let control = self.control.get().ok_or_else(|| Anomaly::from_code(CREATE, "The test cell has no Control process"))?;
        let endpoint = control.process.lifecycle().serving().await?.operator
            .ok_or_else(|| Anomaly::from_code(CREATE, "The test Control process has no operator address"))?;
        let addr = peer::advertised(&endpoint, None)?;
        let pool = owner.pool();
        let reply = control.operator.execute_operator(&addr, Request::Create {
            name: name.to_owned(),
            pool: pool.clone(),
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            window_secs: Some(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW.as_secs()),
            stale_work_bound_micros: None,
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
        control.operator.execute_operator(&peer::advertised(&endpoint, None)?, request).await
    }

    pub async fn fork_desk(&self, node: &Node) -> Result<ForkDesk> {
        let pool = node.pool();
        let records = self.registers.control_records();
        let class = rtdb_cell_registers::pool_class::PoolClass::parse("standard")?;
        records.bind_pool_class(&pool, &class).await?;
        let domain = rtdb_identity_records::issuer_records::StorageBinding::in_memory(node.storage().domain_name());
        records.bind_pool_domain(&pool, &domain).await?;
        let acts = LocalActs { pool: pool.clone(), acts: Arc::clone(node.acts()) };
        let principal = "rtdb".to_owned();
        let caller = CallerScope::Pool { principal: principal.clone(), pool: pool.clone() };
        let audience = rtdb_domain::tenant::DatabaseAudience::for_local(rtdb_domain::names::CellName::try_from(CELL.to_owned())?, &principal, rtdb_domain::tenant::AccountIncarnation::ROOT, None)?;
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
            match control.operator.execute_operator(&addr, Request::Move { name: name.to_owned(), to_pool: to.pool() }).await {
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
        self.start_node_on(options, None).await
    }

    pub async fn start_node_on(&self, options: NodeOptions, cache: Option<Arc<NvmeCache>>) -> Result<Node> {
        self.control.get_or_try_init(|| Box::pin(self.start_control())).await?;
        let subject = NodeSubject::member(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            PoolAddress::new(CELL, options.pool.as_str())?,
        );
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &self.authority.caller(subject), self.authority.trust(), SystemTime::now()).await?;
        let scope = fixture_scope(&options.pool)?;
        let pool = Pool::new(options.pool.as_str());
        let effects = rtdb_effects::system::effects();
        let pool_keks: Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks> =
            Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks(self.log_keks().await?));
        let cluster = match options.generation_lifetime {
            Some(lifetime) => self.logs.clone().rolling_every(lifetime),
            None => self.logs.clone(),
        };
        let opened = rtdb_identity_records::issuer_records::StorageBinding::in_memory(DOMAIN);
        self.registers.control_records().bind_pool_domain(&pool, &opened).await?;
        // The databases of the node share the one resolver of the roots that their parents installed.
        let parent_roots = Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::default());
        let custody = Arc::new(PoolCustody::connect(
            scope, Arc::new(cluster.process(&identity, &effects)?), self.registers.control_records(),
            Arc::clone(effects.monotonic()),
        ).await?);
        let logs: Arc<dyn PoolLogs> = custody.clone();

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
        let network = Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone()));
        let listener = network.bind("[::1]:0".parse::<std::net::SocketAddr>().unwrap().into()).await?;
        let addr = peer::advertised(&listener.local_addr(), None)?;
        // Every node of the test cell seals portable session state under the one key its pool shares.
        let session_state = rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x53; 32]));
        let (server, driver) = Box::pin(ServerDriver::open_hosted_application(configuration, ALLOCATION_LIMIT, Arc::clone(&memory), placed, session_state, effects.clone(), network.clone())).await?;
        let node_id = rtdb_store::register::NodeId::new(identity.node().to_string());
        let claims = custody.open_served(&node_id).await?;
        let membership = Arc::default();
        let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        // As a process has it: a node writes its own pool's queue and asks the others.
        let other_pools = PeerPoolDues::new(
            rtdb_store::register::Cell::new(CELL), pool.clone(), self.registers.control_records(),
            peer::Dialer::new(network.clone(), identity.clone(), rtdb_cell_registers::timing::ACT_TIMEOUT, Arc::clone(effects.wall()))?,
        );
        let registers = self.registers.clone().with_peers(Arc::new(other_pools));
        let own_log = logs.of(&pool).await?;
        let (opener, collection, jobs, keyrings) = self.domain(cache, &registers, &memory, &pool, &node_id, own_log.clone(), Arc::clone(&parent_roots), incidents.clone()).await?;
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
            pool.clone(), own_log, self.registers.control_records(), databases.opener.clone(),
            rtdb_served::claims::ClaimKeeper::Own(Arc::clone(&claims.claims)), Arc::clone(&databases.opener.settings().memory),
            usize::try_from(databases.opener.settings().cache_bytes).unwrap_or(usize::MAX),
            options.admission.max_open,
        );
        let pool_acts = Arc::new(rtdb_cell::agent::pool_acts::PoolActs::new(network.clone(), &identity, Arc::clone(effects.wall()))?);
        let disposal = rtdb_cell::disposal::ended_disposal(
            Arc::clone(effects.wall()), rtdb_store::register::Cell::new(CELL), pool.clone(), registers.clone(), logs.of(&pool).await?,
            Arc::clone(&databases) as Arc<dyn WriterDatabases>,
        );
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
            logs: rtdb_cell_registers::pool_logs::LifecycleLogs { pools: Arc::clone(&logs), parent_roots: Some(parent_roots) },
            databases: Arc::clone(&databases) as Arc<dyn WriterDatabases>,
            disposal,
            opened,
            attachments: Arc::new(server.node().clone()),
            addr,
            standing,
            store_admitted: watch::channel(true).1,
            pool_acts,
            read_placement: None,
            writer_load: None,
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
            node: Arc::clone(&agent) as Arc<dyn peer::node::PeerNode>,
            records: self.registers.control_records(),
            wall: Arc::clone(effects.wall()),
            extension_protocols: vec![Arc::new(peer::idle_owner::IdleOwnerProtocol::new(Arc::clone(&agent), rtdb_adapter_services::idle_owner::MarkTransport::new(&rtdb_budget::memory::MemoryBudget::new(64 << 20))))],
            member_routes: Vec::new(),
            grpc: None,
            roots_rotated: Arc::new(|_| {}),
            membership,
            partner: None,
            images: None,
            served: Some(claims.claims.clone()),
            keeper_probe: Some(claims.probe.clone()),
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
        let heads = rtdb_cell::head_access::HeadAccess::new(self.registers.clone(), Arc::clone(&logs), None, agent.acts().cell().clone());
        self.wait_for_member(&pool, &node_id).await?;
        Ok(Node { identity, pool: options.pool, databases, keyrings, incidents, agent, heads, server, pgwire, pgwire_tls, cancellation, agent_task, tasks, keepers: self.logs.clone(), logs, claims, _standing })
    }

    /// Moves every keeper's clock `by` further ahead. The time that the keepers witness moves, and the wall clocks of the nodes
    /// do not.
    pub fn advance_witness(&self, by: Duration) {
        let mut ahead = self.witness_ahead.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *ahead += i64::try_from(by.as_micros()).expect("a step that fits in µs");
        for keeper in self.logs.keepers() { self.logs.skew(keeper, *ahead); }
    }

    /// The node's own opening of the pool's storage domain over the cell's shared media, reporting to and reading from
    /// `pool`'s registers as `node`, as `rtdb_host::process::node_domain` opens it over S3, the key buckets and KMS.
    async fn domain(
        &self, cache: Option<Arc<NvmeCache>>, registers: &DueStore, memory: &Arc<MemoryBudget>, pool: &Pool, node: &rtdb_store::register::NodeId,
        log: rtdb_cell_registers::pool_logs::ScopedLog,
        parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
        incidents: Arc<dyn rtdb_observe::IncidentSink>,
    ) -> Result<(DatabaseOpener, Arc<rtdb_erasure::DomainCollection>, Arc<rtdb_maintenance::jobs::DomainJobs>, Arc<UnitKeyrings>)> {
        let domain = rtdb_domain::storage_domain::StorageDomain::new(DOMAIN)?;
        let keys = rtdb_keys_fs::files(domain.clone(), self.key_files.0.clone(), Default::default(), &rtdb_effects::system::effects()).await?;
        let (home, kms) = self.key_home().await?;
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(rtdb_keys::keyrings::LineageSecrets::new(Arc::clone(&home), kms.clone()))));
        let (units, _, objects) = self.open_objects(Arc::clone(&keyrings));
        let units = match cache {
            Some(cache) => units.with_nvme_cache(cache, rtdb_unit_contract::ObjectKey::new(DOMAIN)?),
            None => units,
        };
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let lineage_secrets = Arc::new(rtdb_unit_store::birth_records::StorageKeys::new(Arc::clone(&store), Arc::clone(keyrings.lineages()?)));
        let effects = rtdb_effects::system::effects();
        let settings = DatabaseSettings {
            log_quota_bytes: None,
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
            hold_lease: rtdb_unit_store::lineage::fork_fence::FENCE_LEASE,
        };
        let (keys, retirement) = keys.with_retirement();
        let standings = Arc::new(rtdb_cell::standings::CellStandings::new(rtdb_store::register::Cell::new(CELL), self.registers.control_records()));
        let collection = Arc::new(rtdb_erasure::DomainCollection::new(
            ByReachability::new(retirement),
            rtdb_erasure::CollectionParts {
                cell: rtdb_store::register::Cell::new(CELL),
                domain: domain.clone(),
                units: units.clone(),
                keys: keys.clone(),
                options: rtdb_erasure::ErasureOptions::new(settings.pass_resources(), Duration::from_secs(60), rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES),
                registers: self.registers.directory().shared().clone(),
                incidents: Arc::clone(&incidents),
                terminals: Some(rtdb_cell::databases::terminal_retention(self.registers.directory(), rtdb_store::register::Cell::new(CELL))),
                objects: rtdb_unit_store::retirement::ObjectRetirement::new(Arc::new(objects)),
                standings: standings.clone(),
            },
        )?);
        let ports = rtdb_host::database_runtime::install().pool_ports(registers, &rtdb_store::register::Cell::new(CELL), pool, node, &domain, Arc::clone(keyrings.clock()), None);
        let opener = DatabaseOpener::new(OpenerParts {
            log: log.log,
            place: rtdb_writer::opener::PoolPlace { cell: log.scope.cell, pool: log.scope.pool },
            standings,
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
            rtdb_maintenance::derived_kinds::DerivedKinds::typed(), Arc::clone(&settings.memory),
            Arc::clone(&settings.monotonic), Arc::new(rtdb_erasure::ProgressCoverage),
            rtdb_fold_core::erasure::ErasurePolicy::new(rtdb_fold_core::erasure::EraseInflight::DEFAULT), opener.masking_marks().cloned(),
        ).with_head_codec(opener.head_codec()));
        Ok((opener, collection, jobs, keyrings))
    }

    /// One bucket of the cell's key files, as each node opens it.
    fn bucket(&self, name: &str) -> Arc<rtdb_store_fs::bucket::FileBucket> {
        Arc::new(rtdb_store_fs::bucket::FileBucket::new(
            name, self.key_files.0.join(name), Default::default(), rtdb_effects::system::monotonic(),
        ))
    }

    fn kms(&self) -> Result<Arc<rtdb_keys::custody::DomainKey>> {
        rtdb_keys::custody::DomainKey::local(self.key_files.0.join("kms.key"), rtdb_effects::system::entropy())
    }

    /// The keys that wrap each pool's log keys, in two buckets of the log's own under the domain's KMS key.
    async fn log_keks(&self) -> Result<Arc<rtdb_keys::custody::LogPoolKeks>> {
        rtdb_keys::custody::LogPoolKeks::open(
            DOMAIN, self.bucket("log-primary"), self.bucket("log-secondary"),
            rtdb_keys::custody::SERVING_LOG, self.kms()?, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects()),
        ).await.map(Arc::new)
    }

    async fn key_home(&self) -> Result<(Arc<rtdb_keys::keyrings::PublicationKeyHome>, Arc<rtdb_keys::custody::DomainKey>)> {
        let kms = self.kms()?;
        let home = Arc::new(rtdb_keys::keyrings::PublicationKeyHome::open_on(
            DOMAIN, self.bucket("primary"), self.bucket("secondary"),
            &rtdb_keys::keyrings::HomeMedium::LocalFiles, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects()),
        ).await.map_err(|error| Anomaly::from_code(KEY_HOME, error.to_string()))?);
        Ok((home, kms))
    }
}

impl Default for Cell {
    fn default() -> Self { Self::new() }
}

fn fixture_scope(pool: &str) -> Result<Scope> {
    rtdb_cell_registers::pool_name::data_pool(pool)?;
    Ok(Scope { cell: CELL.to_owned().try_into()?, pool: PoolId::new(DOMAIN.to_owned().try_into()?, pool.to_owned().try_into()?) })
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
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db_id.uuid()).await }
    fn opener(&self) -> &DatabaseOpener { &self.opener }
    fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { Some(self.membership.clone()) }
}

/// One running node. Active: its agent and serving engine run on their own tasks until [`Node::kill`].
pub struct Node {
    identity: NodeIdentity,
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
    keepers: LogCluster,
    /// The logs of the cell's pools, with this node's own authority.
    logs: Arc<dyn PoolLogs>,
    /// What this node's readers acknowledged from a log that can still lose its end.
    claims: rtdb_cell_custody::pools::NodeClaims,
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

    /// The key that the seat of a database names this node by.
    pub fn writer_key(&self) -> [u8; 32] { self.identity.key().digest() }

    /// The standing of `db`, and where the log of this node's pool has it.
    pub async fn observed(&self, db: Db) -> Result<Observed> {
        Observed::read(&self.registers().control_records(), self.acts().cell(), self.log(), db).await?
            .ok_or_else(|| Anomaly::from_code(HEAD_2, format!("{db} has no standing")))
    }

    /// The logs of the cell's pools, with this node's own authority.
    pub fn pool_logs(&self) -> &Arc<dyn PoolLogs> { &self.logs }

    /// This node's served log.
    pub fn claims(&self) -> &rtdb_cell_custody::pools::NodeClaims { &self.claims }

    /// Keeps the claims of a reader in this node's served log.
    pub fn claim_keeper(&self) -> rtdb_served::claims::ClaimKeeper { rtdb_served::claims::ClaimKeeper::Own(Arc::clone(&self.claims.claims)) }

    /// What the keepers of this node's pool witness of the time.
    pub async fn witnessed(&self) -> Result<TimeWindow> { self.log().log.time_window().await }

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
        let (read, _) = adapter.adapter_read(Vec::new(), None, AdapterReadEvidence::None, &rtdb_domain::scope::ScopeFilter::Database, &self.cancellation, false).await?;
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
        let (read, _) = adapter.adapter_read(Vec::new(), Some(at), evidence, &rtdb_domain::scope::ScopeFilter::Database, &self.cancellation, false).await?;
        Ok(read)
    }

    /// Fences the source writer and invokes the receiving half of the pinned handoff.
    pub async fn handoff(&self, db: Db, to: &Node) -> Result<Verdict> {
        let budget = &rtdb_cell_membership::dispatch::DispatchBudget::within(&rtdb_effects::system::monotonic(), Duration::from_secs(30));
        let handed = self.acts().move_writer(db, budget).await?.ok_or_else(|| unexpected("handoff", &Outcome::Done))?;
        let (verdict, _) = to.agent.residency().seal_handoff(
            DatabaseId::from(db.0), handed.version, handed.last_writer,
        ).await?;
        Ok(verdict)
    }

    /// Installs a root of `db` that covers every record, and returns the last position under it. The served writer exposes no
    /// flush to the harness, so this parks `db`.
    pub async fn checkpoint(&self, db: Db) -> Result<Lsn> {
        self.park(db).await?;
        match self.observed(db).await?.log {
            LogPlace::Parked { through, .. } => Ok(through),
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
                    tagged.value.position.writer_epoch, tagged.value.position.head_version,
                    rtdb_storage_encoding::coord::Lsn(tagged.value.position.sealed_lsn().unwrap_or_default().0.saturating_add(1)),
                ),
                tagged.value.set.clone(),
            ),
            None => (ReportPosition::sealed(1, 1, rtdb_storage_encoding::coord::Lsn(1)), DueSet::empty()),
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
                        tagged.value.position.writer_epoch, tagged.value.position.head_version,
                        rtdb_storage_encoding::coord::Lsn(tagged.value.position.sealed_lsn().unwrap_or_default().0.saturating_add(1)),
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

    /// Runs the collection due of `db` once, as the node's due runner does.
    pub async fn collect(&self, db: Db) -> Result<()> {
        self.agent.due_runner().fire_purpose(db, &DuePurpose::Collect { due_at_micros: None }).await.map(drop)
    }

    /// Fires every `Dispose` purpose of this node's pool once. Returns the databases whose disposal settled.
    pub async fn dispose_due(&self) -> Result<Vec<Db>> {
        self.fire_due(|p| matches!(p, DuePurpose::Dispose { .. })).await
    }

    /// The passive lifecycle executor on this node.

    pub fn acts(&self) -> &Arc<LifecycleActs> { self.agent.acts() }

    /// The writer-bound head authority on this node.
    pub fn seats(&self) -> &Arc<Seats> { self.agent.seats() }

    /// The log of this node's own pool.
    pub fn log(&self) -> &rtdb_cell_registers::pool_logs::ScopedLog { self.agent.seats().pool_log() }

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
    ) -> Result<(Db, Vec<u8>)> {
        let cut = match (cut_position, self.seats().held(parent)) {
            (Some(position), _) => position,
            (None, Some(seat)) => seat.maintenance().applied_head().await?.applied_version().0,
            (None, None) => {
                let version = self.observed(parent).await?.version();
                self.acts().heads().restore_frontier(parent, version).await?.version.0
            }
        };
        let child = Db(uuid::Uuid::new_v4());
        let name = DatabaseName::parse(child_name)?;
        match self.acts().fork(parent, child, &name, cut, None).await? {
            LifecycleOutcome::Forked { child, birth_bytes, .. } => Ok((child, birth_bytes)),
            other => Err(Anomaly::from_code(FORK, format!("fork answered {other:?}"))),
        }
    }

    /// Forks `parent` as of `as_of_micros` into `child_name`.
    pub async fn fork_as_of(&self, parent: Db, child_name: &str, as_of_micros: i64) -> Result<(Db, Vec<u8>)> {
        let (_, cut) = self.seats().resolve_restore_time(parent, as_of_micros).await?;
        self.fork(parent, child_name, Some(cut.position)).await
    }

    /// Drops `db` bound to `name`.
    pub async fn drop_db(&self, db: Db, name: &str) -> Result<LifecycleOutcome> {
        let db_name = DatabaseName::parse(name)?;
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: now_micros() + 60_000_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
        self.acts().drop_database(db, &db_name, record, DropScope::Ordinary).await
    }

    /// The last commit of `db`, as its recorded head says it.
    pub async fn last_commit(&self, db: Db) -> Result<u64> {
        let version = self.observed(db).await?.version();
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
            retry_digest: digest,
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
                rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW,
                evidence,
                rtdb_cell_registers::records::LossStated {
                    stated_by: "operator.e2e.alice".into(),
                    stated_at_millis: 1_000,
                },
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
        use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
        use rtdb_submit::submit::{Evidence, Instant, Mutation, PutRow, Submit, Term};
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let _hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        let seat = self.agent.seats().held(db).ok_or_else(|| Anomaly::from_code(NOT_LOCAL, "The fork fixture has no local writer"))?;
        let handle = seat.handle();
        let table = TableName::new("app", "fork_docs").expect("a typed fixture table");
        let declaration = define.then(|| Mutation::Define(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "v".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: expires.is_some(), primary_key: vec!["_id".into()], partition_by: None,
        }));
        let writes = rows.iter().map(|&(place, id, text)| Mutation::Put {
            table: table.clone(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: Default::default(),
                valid_from: None, valid_to: None, expires: expires.map(Instant::At),
                columns: [("v".into(), Term::Value(Value::Utf8(text.into())))].into(),
            },
        });
        let receipt = handle.adapter_submit(handle.adapter_writer().await?.epoch, [7; 32], Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(), guards: vec![],
            ops: declaration.into_iter().chain(writes).collect(), within: None,
        }, None, rtdb_domain::scope::DecisionScope::unrestricted()).await?.0;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the fork fixture rows apply: {:?}", receipt.adapter);
        Ok(())
    }

    /// Adds to one owner counter of `db`, whose window stays open for the whole test.
    pub async fn add_owner_counter(&self, db: Db) -> Result<()> {
        use rtdb_bounds::{owner_counter::CounterActor, owner_counter::{Add, Key}};
        use rtdb_submit::submit::{Evidence, Mutation, Submit};
        let db_id = DatabaseId::from(db.0);
        let (verdict, hold) = self.agent.residency().wake(db_id, WakeKind::Demand).await?;
        let _hold = hold.ok_or_else(|| Anomaly::from_code(NOT_ACCEPTED, format!("{verdict:?}")))?;
        let seat = self.agent.seats().held(db).ok_or_else(|| Anomaly::from_code(NOT_LOCAL, "The counter fixture has no local writer"))?;
        let handle = seat.handle();
        let submit = Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(), guards: vec![],
            ops: vec![Mutation::AddOwnerCounter(Add {
                key: Key { window_end_micros: 1 << 60, scope: b"meter".to_vec() }, close_at_micros: (1 << 60) + 1, amount: 7,
            })],
            within: None,
        };
        let options = rtdb_tx_contract::adapter::AdapterSubmitOptions { counter_actor: Some(CounterActor::new([7; 32])), ..Default::default() };
        let receipt = handle.adapter_submit_ordered(
            handle.adapter_writer().await?.epoch, [7; 32], submit, None, rtdb_domain::scope::DecisionScope::unrestricted(),
            Default::default(), None, options, None,
        ).await?.0;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "the counter applies: {:?}", receipt.adapter);
        Ok(())
    }

    /// Erases the `docs` entities `ids`, every version of them, as one transaction.
    pub async fn erase(&self, db: Db, ids: &[i64]) -> Result<()> {
        pass_writes().await;
        self.transact(db, RowEffect::Erase { table: docs(), ids: ids.iter().copied().map(EntityId::Integer).collect() },
            uuid::Uuid::new_v4().into_bytes()).await.map(drop)
    }

    /// One erase-only submit as pool ingress sends it (data-api's adapter exchange, 8638548935): a serving writer is
    /// asked first, and asked again for erasure when the database answers `rtdb/suspended`; the unit erasure runs
    /// on the writer reached, held in use for it.
    pub async fn erase_through_ingress(&self, db: Db, unit: Vec<u8>) -> Result<()> {
        use rtdb_cell::agent::mover::{AdapterOrigin, AdapterWriter};
        use rtdb_submit::submit::{EraseScope, Evidence, Mutation, Submit};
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
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(db_id).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(uuid::Uuid::new_v4().into_bytes()).unwrap(),
            guards: vec![],
            ops: vec![Mutation::Erase(EraseScope { scope_keys: [unit].into() })],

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
            request_memory: None, anchor: Default::default(),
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
        for keeper in self.keepers.keepers() { self.keepers.cut(&self.identity, keeper, true); }
        // Graceful agent cancellation withdraws membership. A crash leaves the current record to expire.
        self.agent_task.abort();
        self.cancellation.cancel();
        self.server.shutdown();
        while self.tasks.join_next().await.is_some() {}
    }
}

fn docs() -> TableRef { TableRef::new("public", "docs") }

fn unexpected(act: &str, outcome: &Outcome<Db, Pool>) -> Anomaly {
    Anomaly::from_code(OUTCOME, format!("{act} answered {outcome:?}"))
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

    /// Prepares `sql` on the session.
    pub async fn prepare(&self, sql: &str) -> Result<Prepared> {
        Ok(Prepared(self.client.prepare(sql).await.map_err(pg_error)?))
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
