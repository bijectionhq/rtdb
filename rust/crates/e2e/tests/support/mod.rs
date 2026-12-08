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

mod visible_rows;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::placed_roots::{ColdImage};
use rtdb_writer::{DomainOptions, DomainStorage, WriterHandle};
use rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_erasure::ByReachability;
use rtdb_store::register::{Db, Millis, Pool};
use rtdb_cell::registers::Registers;
use rtdb_store::{ObjectStore, Condition as RegisterCondition, PutOutcome};
use rtdb_cell::due_queue::DueKind;
use rtdb_identity::local::LocalAuthority;
use rtdb_identity::{Certified, IdentityPort, NodeIdentity, NodeKey, PoolAddress, Standing, NodeSubject};
use logkeeper::{Condition, KeeperPort, LogConfig, RegisterError, RegisterStore, Tag};
use logkeeper_testkit::MemoryKeepers;
use rtdb_log::keeper::LogTier;
use logkeeper_contract::HeadRecord;
use logkeeper_contract::{DbRef, Key32, ListedSegmentKey, SegmentKeyError, SegmentKeys};
use logkeeper_contract::SegmentKey as ContractSegmentKey;
use logkeeper_contract::{BoxFuture, CellId, Checkpoint, Head, HeadVersion, KeeperId, Lsn, NodeId as KeeperNodeId, PoolId, Record, SegmentId, SegmentRef, TimeWitness};
use logkeeper_contract::{KeyDigest, ReadResult, Scope as LogScope, WriteResult};
use rtdb_log::{CellLimits, PoolLog};
use rtdb_cell::agent::admission::AdmissionOptions;
use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, residency::WakeKind};
use rtdb_cell::{PoolLogs, lifecycle::LifecycleLogs};
use rtdb_cell::decide::Outcome;
use rtdb_cell::lifecycle::CellLifecycle;
use rtdb_cell::peer::{Verdict, catalog_name};
use rtdb_value::coord::DatabaseId;
use rtdb_cell::databases::{MemberWorkers, WriterDatabases, writer_storage};
use rtdb_host::config::NodeConfiguration;
use rtdb_host::{PlacedOptions, ServerDriver, ServerHandle};
use rtdb_store::memory::MemoryStore;
use rtdb_unit_store::keyrings::UnitKeyrings;
use rtdb_fold_persisted::meta::{RankedIndexDefinition, RankedIndexKind};
use rtdb_tx::transact::{Cell as TxCell, Declaration, Op, Receipt, Row, Transact, Window};
use rtdb_session::{AdapterAttachment, feeds::AdapterReadEvidence};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value},
    rtdb_cell::database_handle::read_selector::ReadSelector,
    rtdb_tx::transaction_api::RANKED_INDEX_DECLARATIONS,
};
use logkeeper::PortError;
use logkeeper_contract::Clock as _;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

// M4 plan: harness hooks the planned scenarios in `tests/scenarios.rs` need.
// Built:
// - Head with version: `Node::head_version(db)`, `log.head(db)` through the node's Logkeeper log handle.
// - Key home: `Cell::segment_key(pool, db, segment)`, K_S read through keyhome's `SegmentKeys` client (absent, present
//   with the key, or retired by a tombstone), and `Cell::segment_keys()` listing every `keys/e2e/db/<db>/seg/` object.
// - Keeper bytes: `Cell::stored(pool, keeper, segment)`, the records one keeper holds, read raw at that keeper.
// - Segment bounds: `NodeOptions::segment_lifetime` (D_SEG) and `NodeOptions::max_segment_records` (the per-K_S
//   encryption bound), Logkeeper's `LogConfig` fields.
// - Segment drop: `Node::drop_segment(segment, coverage)`, the §0 drop under a covering checkpoint.
// - Pools: `Cell::start_node_in(pool)`, `Node::move_to(db, name, to)`, `Node::handoff(db, to)`; a redirect is what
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
    /// The writer tick's step (`AgentOptions::reseal_every`, `quiet_visit_every` and β); 250 ms by default.
    pub writer_tick: Option<Duration>,
    /// The least time between a writer's job passes (`AgentOptions::job_every`); 30 s by default.
    pub job_every: Option<Duration>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        Self { pool: POOL.into(), admission: AdmissionOptions::default(), segment_lifetime: None, max_segment_records: None, writer_tick: None, job_every: None }
    }
}

/// The code of a session the node refused to open, as one does while a roll reopens the database on a fresh
/// writer.
pub const PGWIRE_CONNECT: &str = "rtdb.e2e/pgwire-connect";

/// What the key home holds for a segment's key, K_S.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentKey {
    Absent,
    /// The key, opened under its pool's key-encryption key.
    Present(keyhome::Key32),
    /// Deleted: a tombstone retired the path.
    Retired,
}

/// The suffix `keyhome::FileKeyBucket` gives every object file (`keyhome::files::LEAF_SUFFIX`, not exported).
const LEAF_SUFFIX: &str = ".obj";

/// The keepers' writer silence `q`.
pub const Q: Duration = Duration::from_millis(1000);

/// How long a node's member record outlives its last renewal: a killed node stops counting as alive after this.
pub const MEMBER_TTL: Duration = Duration::from_secs(2);

const LIMITS: CellLimits = CellLimits::from_quiet_ms(1000, 1 << 30, 1 << 20);

const ALLOCATION_LIMIT: usize = 512 << 20;

/// What a cell's nodes share. Passive: nodes act on it, it acts on nothing.
pub struct Cell {
    keepers: MemoryKeepers,
    registers: Registers,
    register_store: rtdb_store::register::RegisterStore,
    authority: Arc<LocalAuthority>,
    /// The storage domain's objects: the S3 bucket every node of the pool opens.
    objects: Arc<MemoryStore>,
    /// The domain's key media as `domainStorage.keyService.files` lays them out: the key service's two media, the key
    /// home's two key buckets and its local KMS key, and the native node's lineage store.
    key_files: tempdir::Dir,
    /// How far every keeper's clock has been moved ahead ([`Cell::advance_witness`]), µs.
    witness_ahead: std::sync::Mutex<i64>,
    /// Every head register CAS any node of the cell made.
    head_cases: Arc<std::sync::Mutex<HeadCases>>,
    /// Every `K_S` any node of the cell asked the key home to create, with the data key it wraps.
    created_keys: Arc<std::sync::Mutex<Vec<SegmentKeyCreation>>>,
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
        // Keepers answer witness requests only for their own cell, as production keepers do.
        let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms)
            .in_cell(CellId::new(CELL).expect("a valid cell name"))
            .expect("fresh keepers take a cell");
        let objects: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let register_store = rtdb_store::register::RegisterStore::new(objects.clone());
        Self {
            keepers,
            registers: Registers::new(objects.clone()),
            register_store,
            authority: LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), rtdb_log::keeper::subject::LogkeeperSubjectCodec).expect("a fake cell CA"),
            objects: Arc::new(MemoryStore::default()),
            key_files: tempdir::Dir::new(),
            witness_ahead: std::sync::Mutex::new(0),
            head_cases: Arc::default(),
            created_keys: Arc::default(),
        }
    }

    pub fn keepers(&self) -> &MemoryKeepers { &self.keepers }

    /// The directory the domain's key media live under.
    pub fn key_files(&self) -> &std::path::Path { &self.key_files.0 }

    pub fn register_store(&self) -> &rtdb_store::register::RegisterStore { &self.register_store }

    /// The storage domain's object store, as S3 holds it.
    pub fn objects(&self) -> &Arc<MemoryStore> { &self.objects }

    /// Starts one node of the pool `POOL`.
    pub async fn start_node(&self) -> Result<Node> { self.start_node_with(NodeOptions::default()).await }

    /// Starts one node of `pool`.
    pub async fn start_node_in(&self, pool: &str) -> Result<Node> {
        self.start_node_with(NodeOptions { pool: pool.into(), ..NodeOptions::default() }).await
    }

    /// Starts one node as `options` says.
    pub async fn start_node_with(&self, options: NodeOptions) -> Result<Node> {
        let subject = NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: PoolAddress::new(CELL, options.pool.as_str())?,
        };
        let identity = NodeIdentity::obtain(&self.authority.caller(subject), self.authority.trust(), SystemTime::now()).await?;
        let me = identity.key().digest();
        let cell = CellId::new(CELL).expect("a valid cell name");
        let pool = PoolId::new(&options.pool).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/pool", "not a pool name"))?;
        let port: Arc<dyn KeeperPort> =
            self.keepers.port(me, KeeperNodeId(identity.node().as_uuid().as_u128()), cell.clone(), pool);
        let mut config = LogConfig::new(Q);
        config.call_timeout = Duration::from_millis(300);
        config.retries = 1;
        config.fresh_deadline = Duration::from_secs(3);
        if let Some(lifetime) = options.segment_lifetime { config.segment_lifetime = lifetime; }
        if let Some(records) = options.max_segment_records { config.max_segment_records = records; }
        let (home, kms) = self.key_home().await?;
        let segment_keys = Arc::new(CreatedKeys {
            home: keyhome::SegmentKeys::new(home, kms),
            created: Arc::clone(&self.created_keys),
        });
        // The roots the log's checkpoints name are fetched from the root cache the node's databases share; the tier
        // takes it at construction (API-v1: no `set_root_fetch`).
        let parent_roots = Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached());
        let tier = LogTier::new(port, self.head_registers(), rtdb_log::keeper::Placement::Static(self.keepers.members()), cell.clone(), LIMITS.quiet_ms, config,
            self.keepers.identities(), segment_keys, Arc::clone(&parent_roots) as Arc<dyn logkeeper_contract::RootFetch>)
            .map_err(|error| Anomaly::fault("rtdb.e2e/log-tier", error.to_string()))?;
        let logs: Arc<dyn PoolLogs> = Arc::new(TierLogs { tier, cell, verifier: self.keepers.identities() });

        let yaml = format!(
            "server: {{port: 0}}\nflightSql: null\nhealthz: null\ncompactor: {{threads: 0}}\n\
             domainStorage: {{domain: {DOMAIN}, keyService: {{files: '{}'}}}}",
            self.key_files.0.display(),
        );
        let configuration = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false, std::time::UNIX_EPOCH)?;
        let memory = MemoryBudget::new(configuration.node_options(ALLOCATION_LIMIT)?.execution_memory_bytes);
        let placed = PlacedOptions { capabilities: None, flight_peer: None, exact_replicas: None, ..Default::default() };
        let effects = rtdb_effects::system::effects();
        // The node's source registry, as `start_node` builds it: this build installs no adapter, so it refuses every bind.
        let sources = rtdb_host::source_kinds(&self.source_credentials()?, &effects, configuration.egress.clone());
        let (server, driver) = Box::pin(ServerDriver::open_placed_application(configuration, ALLOCATION_LIMIT, Arc::clone(&memory), placed, effects.clone())).await?;
        let node_id = rtdb_store::register::NodeId::new(identity.node().to_string());
        let pool = Pool::new(options.pool.as_str());
        let workers = MemberWorkers::new(Arc::default(), pool.clone(), Arc::clone(effects.wall()));
        let (storage, keyrings) = self.domain_storage(&memory).await?;
        let storage = writer_storage(storage, &self.registers, rtdb_store::register::Cell::new(CELL), &pool, &node_id)
            .with_parent_roots(Arc::clone(&parent_roots));
        let pgwire = server.primary_pgwire().ok_or_else(|| Anomaly::fault("rtdb.e2e/pgwire", "The node has no pgwire listener"))?.address();
        let (_standing, standing) = watch::channel(Standing::Serving { not_after: identity.not_after() });
        let agent = Agent::new(AgentParts {
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::clone(effects.wall()),
            identity: identity.clone(),
            registers: self.registers.clone(),
            logs: LifecycleLogs { pools: Arc::clone(&logs), parent_roots: Some(parent_roots) },
            databases: Arc::new(DomainDatabases { storage: storage.clone(), workers }),
            sources,
            retries: None,
            attachments: Arc::new(server.node().clone()),
            // No peer listener: a planned move's dial to this address fails, and the database fails over after `q`.
            addr: "127.0.0.1:9".into(),
            standing,
            options: AgentOptions {
                park_after: None, member_ttl: MEMBER_TTL, timers_every: Duration::from_millis(500), admission: options.admission,
                // A tick inside a short segment lifetime's roll lead, and with no idle parking an idle database visited
                // as often, so a scenario's writer rolls before Logkeeper expires its segment.
                reseal_every: options.writer_tick.unwrap_or(Duration::from_millis(250)),
                quiet_visit_every: options.writer_tick.unwrap_or(Duration::from_millis(250)),
                job_every: options.job_every.unwrap_or(AgentOptions::default().job_every),
                ..AgentOptions::default()
            },
        })?;
        let cancellation = CancellationToken::new();
        let mut tasks = JoinSet::new();
        tasks.spawn(driver.run());
        {
            let agent = Arc::clone(&agent);
            let cancellation = cancellation.clone();
            tasks.spawn(async move { agent.run(cancellation).await; Ok(()) });
        }
        let heads = rtdb_cell::head_access::HeadAccess::new(self.registers.clone(), logs, None, agent.cell().cell().clone());
        Ok(Node { identity, me, pool: options.pool, storage, keyrings, agent, heads, server, pgwire, cancellation, tasks, keepers: self.keepers.clone(), _standing })
    }

    /// K_S of `segment` of `db` under `pool`'s KEK, read through the key home's segment-key client
    /// (`keyhome::SegmentKeys`, a fresh one with nothing cached) from `keys/e2e/db/<db>/seg/<segment>`.
    pub async fn segment_key(&self, pool: &str, db: Db, segment: SegmentId) -> Result<SegmentKey> {
        let (home, kms) = self.key_home().await?;
        match keyhome::SegmentKeys::new(home, kms).segment_key(pool, db.0.as_u128(), segment.0).await {
            Ok(key) => Ok(SegmentKey::Present(key)),
            Err(keyhome::Error::Punctured) => Ok(SegmentKey::Retired),
            Err(keyhome::Error::Invalid(message)) if message.ends_with("does not exist") => Ok(SegmentKey::Absent),
            Err(error) => Err(Anomaly::fault("rtdb.e2e/key-home", error.to_string())),
        }
    }

    /// Every head CAS that applied to `db`'s head register, in version order, and every one that lost its condition.
    pub fn head_cases(&self, db: Db) -> HeadCases {
        let cases = self.head_cases.lock().unwrap();
        let of = |records: &[HeadRecord]| -> Vec<HeadRecord> {
            records.iter().filter(|record| record.db.db == logkeeper_contract::DbId(db.0.as_u128())).cloned().collect()
        };
        let mut applied = of(&cases.applied);
        // Two nodes' puts may push out of the order the store applied them in; a register's versions are that order.
        applied.sort_by_key(|record| record.version);
        HeadCases { applied, lost: of(&cases.lost) }
    }

    /// Every `K_S` a node of the cell asked to create, with the data key it wraps, in the order asked. A create is
    /// recorded before it is written, so every key file's create is here once the file exists.
    pub fn created_keys(&self) -> Vec<(SegmentId, [u8; 32])> { self.created_keys.lock().unwrap().clone() }

    fn head_registers(&self) -> Arc<HeadRegisters> {
        Arc::new(HeadRegisters { store: Arc::clone(&self.register_store), cases: Arc::clone(&self.head_cases) })
    }

    /// Every database and segment with an object under `keys/e2e/db/<db>/seg/` in the key home's primary bucket,
    /// tombstones included. This walks the bucket's directory rather than listing through the key home, which leaves
    /// tombstones out.
    pub fn segment_keys(&self) -> Result<Vec<(Db, SegmentId)>> {
        let hex = |name: &str| u128::from_str_radix(name, 16).ok();
        let databases = self.key_files.0.join("primary").join("keys").join(DOMAIN).join("db");
        let mut keys = Vec::new();
        for database in read_directory(&databases)? {
            let Some(db) = database.file_name().to_str().and_then(hex) else { continue };
            for file in read_directory(&database.path().join("seg"))? {
                let name = file.file_name();
                if let Some(segment) = name.to_str().and_then(|name| name.strip_suffix(LEAF_SUFFIX)).and_then(hex) {
                    keys.push((Db(uuid::Uuid::from_u128(db)), SegmentId(segment)));
                }
            }
        }
        keys.sort();
        Ok(keys)
    }

    /// The records `keeper` holds for `segment` of a database in `pool`, as it stores them, read at that keeper alone
    /// by an in-scope caller that is not the writer. A keeper that holds nothing for it (dropped, never placed)
    /// answers its refusal.
    pub async fn stored(&self, pool: &str, keeper: KeeperId, segment: SegmentId) -> Result<std::result::Result<Vec<(Lsn, Record)>, SegRefusal>> {
        let reader = RawKeeper::new(&self.keepers, [0xE2; 32], KeeperNodeId(0), CELL, pool)?;
        let mut held = Vec::new();
        let mut from = Lsn(0);
        loop {
            match reader.call(keeper, SegRequest::Read { segment, from, max: 256 }).await? {
                SegReply::Records { records, .. } if records.is_empty() => return Ok(Ok(held)),
                SegReply::Records { records, .. } => {
                    from = Lsn(records.last().expect("a page with records").0.0 + 1);
                    held.extend(records);
                }
                SegReply::Refused(refusal) => return Ok(Err(refusal)),
                other => return Err(Anomaly::fault("rtdb.e2e/stored", format!("a read answered {other:?}"))),
            }
        }
    }

    /// A node certificate for `{CELL, pool}` and a fresh node id over `key`, as the cell's CA issues it, and what a
    /// keeper derives from it: the names it carries and the key's digest.
    pub async fn certificate(&self, pool: &str, key: &NodeKey) -> Result<Certified> {
        let port = self.authority.caller(NodeSubject { node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), scope: PoolAddress::new(CELL, pool)? });
        let certificate = port.obtain(key).await?;
        port.verify(certificate.chain(), SystemTime::now())
    }

    /// Keeper requests as `certified` speaks them: its key, cell and pool, as a keeper derives them from the
    /// authenticated peer.
    pub fn raw_keeper(&self, certified: &Certified) -> Result<RawKeeper> {
        RawKeeper::new(&self.keepers, certified.key, KeeperNodeId(certified.node.as_uuid().as_u128()), &certified.scope.cell, &certified.scope.pool)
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
        let cell = CellId::new(CELL).expect("a valid cell name");
        let pool = PoolId::new(pool).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/pool", "not a pool name"))?;
        let port: Arc<dyn KeeperPort> = self.keepers.port([0xE2; 32], KeeperNodeId(0), cell.clone(), pool.clone());
        let (home, kms) = self.key_home().await?;
        let log = logkeeper::Log::new(
            port, self.head_registers(), Arc::new(keyhome::SegmentKeys::new(home, kms)),
            logkeeper::KeeperSet::new(self.keepers.members()), cell.clone(), pool.clone(), LogConfig::new(Q),
            self.keepers.identities(), Arc::new(logkeeper_contract::NoRoots),
        ).map_err(|error| Anomaly::fault("rtdb.e2e/witness", error))?;
        let witnessed = log.witness(&logkeeper_contract::Scope { cell, pool }, nonce()).await
            .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/witness", format!("{error:?}")))?;
        Ok(witnessed.time)
    }

    /// The node's own opening of the pool's storage domain over the cell's shared media, as
    /// `rtdb_host::process::domain_storage` opens it over S3, the key buckets and KMS.
    async fn domain_storage(&self, memory: &Arc<MemoryBudget>) -> Result<(DomainStorage, Arc<UnitKeyrings>)> {
        let domain = rtdb_unit_store::crypt::StorageDomain::new(DOMAIN)?;
        let store: Arc<dyn rtdb_unit_store::ObjectStore> = self.objects.clone();
        let keys = rtdb_unit_store::crypt::BucketKeyService::files(domain.clone(), self.key_files.0.clone()).await?;
        let (home, kms) = self.key_home().await?;
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(Arc::clone(&home), Arc::clone(&kms)))));
        let lineage_secrets = Arc::new(KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages())));
        let effects = rtdb_effects::system::effects();
        let options = DomainOptions {
            monotonic: Arc::clone(effects.monotonic()),
            wall: Arc::clone(effects.wall()),
            limits: rtdb_fold_persisted::catalog::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            // Every acknowledged batch is due a flush at once, so roots follow writes closely.
            flush_max_age: Duration::ZERO,
            cache_bytes: 16 << 20,
            memory: memory.scope(),
            buffer_bytes: 16 << 20,
            disposal_pace: Duration::from_secs(60),
            derived_kinds: rtdb_fold_persisted::derived::DerivedKinds::new(
                rtdb_host::node_assembly::default_artefact_kinds(),
            )?,
            read_cache: None,
            plaintext_tier: rtdb_unit_store::unit_store::PlaintextTier::Off,
            lineage_secrets,
            erase_backlog: rtdb_writer::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_writer::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_writer::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_writer::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        };
        let (keys, retirement) = keys.with_retirement::<rtdb_erasure::CondemnedSeries>();
        Ok((DomainStorage::new(domain, store, keys, Arc::clone(&keyrings), options, Arc::new(rtdb_cell::DomainCollection(ByReachability::new(retirement))))?, keyrings))
    }

    /// The domain's source credentials over the cell's key files, as each node opens them.
    fn source_credentials(&self) -> Result<Arc<dyn rtdb_keys::secret_vault::SecretVault>> {
        let key_home = |error: keyhome::Error| Anomaly::fault("rtdb.e2e/key-home", error.to_string());
        let root = &self.key_files.0;
        let kms: Arc<dyn keyhome::Kms> = Arc::new(keyhome::FileKms::open(root.join("kms.key")).map_err(key_home)?);
        Ok(Arc::new(rtdb_keys::secret_vault::KeyHomeSecretVault::new(
            DOMAIN,
            Arc::new(keyhome::FileKeyBucket::new("primary", root.join("primary"))),
            Arc::new(keyhome::FileKeyBucket::new("secondary", root.join("secondary"))),
            kms,
        )?))
    }

    /// The domain's key home over the cell's key files, as each node opens it: segment keys and lineage secrets alike.
    async fn key_home(&self) -> Result<(Arc<keyhome::KeyHome>, Arc<dyn keyhome::Kms>)> {
        let key_home = |error: keyhome::Error| Anomaly::fault("rtdb.e2e/key-home", error.to_string());
        let root = &self.key_files.0;
        let kms: Arc<dyn keyhome::Kms> = Arc::new(keyhome::FileKms::open(root.join("kms.key")).map_err(key_home)?);
        let home = Arc::new(keyhome::KeyHome::open(
            DOMAIN,
            Arc::new(keyhome::FileKeyBucket::new("primary", root.join("primary"))),
            Arc::new(keyhome::FileKeyBucket::new("secondary", root.join("secondary"))),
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
    fn new(keepers: &MemoryKeepers, key: [u8; 32], node: KeeperNodeId, cell: &str, pool: &str) -> Result<Self> {
        let cell = CellId::new(cell).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/cell", "not a cell name"))?;
        let pool = PoolId::new(pool).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/pool", "not a pool name"))?;
        Ok(Self(keepers.port(key, node, cell, pool)))
    }

    /// One request to `keeper`.
    pub async fn call(&self, keeper: KeeperId, request: SegRequest) -> Result<SegReply> {
        self.0.call(keeper, request).await.map_err(|error: PortError| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/keeper", format!("keeper {keeper:?}: {error:?}"))
        })
    }
}

struct TierLogs {
    tier: LogTier,
    cell: CellId,
    verifier: Arc<logkeeper_testkit::TestIdentities>,
}

impl PoolLogs for TierLogs {
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/pool", "not a pool name"))?;
        let log = self.tier.log(&pool).map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/log-tier", error.to_string()))?;
        let scope = LogScope { cell: self.cell.clone(), pool };
        Ok(PoolLog::new(log, Arc::clone(&self.verifier) as Arc<dyn logkeeper_contract::IdentityVerifier>, LIMITS, scope).with_scoped_heads(self.tier.scoped_heads()))
    }
}

/// Logkeeper's head registers, `head/<pool>/<hh>/<db>`, beside the directory's own registers on the cell's registers
/// store, as the host keeps them.
struct HeadRegisters {
    store: rtdb_store::register::RegisterStore,
    cases: Arc<std::sync::Mutex<HeadCases>>,
}

type SegmentKeyCreation = (SegmentId, [u8; 32]);

/// The key home's segment keys, recording each create on the cell.
struct CreatedKeys {
    home: keyhome::SegmentKeys,
    created: Arc<std::sync::Mutex<Vec<SegmentKeyCreation>>>,
}

impl SegmentKeys for CreatedKeys {
    fn create<'a>(&'a self, db: &'a DbRef, segment: SegmentId, expected: HeadVersion, key: &'a Key32) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        self.created.lock().unwrap().push((segment, *key.as_bytes()));
        self.home.create(db, segment, expected, key)
    }

    fn get<'a>(&'a self, db: &'a DbRef, segment: SegmentId) -> BoxFuture<'a, std::result::Result<ContractSegmentKey, SegmentKeyError>> {
        self.home.get(db, segment)
    }

    fn delete<'a>(&'a self, db: &'a DbRef, segment: SegmentId) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        self.home.delete(db, segment)
    }

    fn list<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, std::result::Result<Vec<ListedSegmentKey>, SegmentKeyError>> {
        self.home.list(db)
    }
}

/// The entries of `directory`, none if it does not exist.
fn read_directory(directory: &std::path::Path) -> Result<Vec<std::fs::DirEntry>> {
    match std::fs::read_dir(directory) {
        Ok(entries) => entries.collect::<std::io::Result<Vec<_>>>().map_err(|error| Anomaly::fault("rtdb.e2e/key-home", error.to_string())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(Anomaly::fault("rtdb.e2e/key-home", error.to_string())),
    }
}

/// Head register CASes, as [`Cell::head_cases`] answers them.
#[derive(Debug, Default)]
pub struct HeadCases {
    pub applied: Vec<HeadRecord>,
    pub lost: Vec<HeadRecord>,
}

fn register_error(error: Anomaly) -> RegisterError {
    if error.code == rtdb_store::register::OUTCOME_UNKNOWN {
        RegisterError::Ambiguous
    } else if error.category == AnomalyCategory::Busy {
        RegisterError::Busy
    } else {
        RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default()))
    }
}

impl RegisterStore for HeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let held = self.store.get_tagged(key).await.map_err(register_error)?;
            Ok(held.map(|(bytes, tag)| (bytes, Tag(tag.entity_tag().unwrap().to_owned()))))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: bytes::Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => RegisterCondition::Absent,
                Condition::Matches(tag) => RegisterCondition::Matches(rtdb_store::Tag::new(tag.0)),
            };
            let record = rtdb_log::scoped_head::decode_head_record(&bytes).expect("a head register holds a head record");
            match self.store.put_if(key, bytes, expect).await.map_err(register_error)? {
                PutOutcome::Applied(tag) => {
                    self.cases.lock().unwrap().applied.push(record);
                    Ok(Tag(tag.entity_tag().unwrap().to_owned()))
                }
                PutOutcome::Conflict => {
                    self.cases.lock().unwrap().lost.push(record);
                    Err(RegisterError::Lost)
                }
            }
        })
    }
}

/// The node's databases over its own opening of the storage domain, as `rtdb_cell::databases::writer_databases` builds them.
struct DomainDatabases {
    storage: DomainStorage,
    workers: Arc<MemberWorkers>,
}

#[async_trait::async_trait]
impl WriterDatabases for DomainDatabases {
    async fn writer_database(&self, db_id: DatabaseId) -> Result<WriterHandle> { self.storage.writer_database(db_id.uuid()).await }
    async fn reader_database(&self, db_id: DatabaseId) -> Result<WriterHandle> { self.storage.reader_database(db_id.uuid()).await }
    async fn newest_root(&self, db_id: DatabaseId) -> Result<Option<ColdImage>> { self.storage.newest_root(db_id.uuid()).await }
    fn storage(&self) -> &DomainStorage { &self.storage }
    fn workers(&self) -> Option<Arc<MemberWorkers>> { Some(Arc::clone(&self.workers)) }
}

/// One running node. Active: its agent and serving engine run on their own tasks until [`Node::kill`].
pub struct Node {
    identity: NodeIdentity,
    me: [u8; 32],
    pool: String,
    storage: DomainStorage,
    /// The node's opening of the domain's keyrings: what unseals a stored unit.
    keyrings: Arc<UnitKeyrings>,
    agent: Arc<Agent>,
    heads: rtdb_cell::head_access::HeadAccess,
    server: ServerHandle,
    pgwire: std::net::SocketAddr,
    cancellation: CancellationToken,
    tasks: JoinSet<Result<()>>,
    keepers: MemoryKeepers,
    _standing: watch::Sender<Standing>,
}

impl Node {
    pub fn identity(&self) -> &NodeIdentity { &self.identity }

    pub fn agent(&self) -> &Arc<Agent> { &self.agent }

    pub async fn head_evidence(&self, db: Db) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        self.read_head_evidence(db, None).await
    }

    pub async fn scoped_head_evidence(&self, db: Db, epoch: u64) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        self.read_head_evidence(db, Some(epoch)).await
    }

    async fn read_head_evidence(&self, db: Db, epoch: Option<u64>) -> Result<rtdb_cell::head_evidence::ConfirmedHead> {
        let history = rtdb_cell::seal_history::SealHistory::new(Arc::clone(self.storage.store()), self.storage.domain_name().into());
        self.heads.read(&self.pool, db.0, epoch, Some(&history)).await
    }

    /// The pool this node serves.
    pub fn pool(&self) -> Pool { Pool::new(self.pool.as_str()) }

    /// The key a `Hot` head names this node by.
    pub fn writer_key(&self) -> KeyDigest { self.me }

    /// `db`'s head and its version, read through this node's Logkeeper log of its own pool.
    pub async fn head_version(&self, db: Db) -> Result<(Head, HeadVersion)> {
        let versioned = self.lifecycle().log().database(db.0).head().await
            .map_err(|error| Anomaly::fault("rtdb.e2e/head", format!("{error:?}")))?;
        Ok((versioned.value, versioned.version))
    }

    pub async fn adapter_read_at_head(&self, db: Db, writer_epoch: u64) -> Result<u64> {
        let name = catalog_name(DatabaseId::from(db.0));
        let database = self.server.node().catalog().database(&name)?;
        let adapter = database.adapter();
        adapter.adapter_scope(writer_epoch, Some(&self.pool)).await?;
        let (read, _) = adapter.adapter_read(Vec::new(), None, AdapterReadEvidence::None, &self.cancellation).await?;
        adapter.adapter_scope(writer_epoch, Some(&self.pool)).await?;
        Ok(read.cut.basis.position())
    }

    /// A planned handoff of `db`, which this node writes, to `to` in the same pool: this node fences its segment and
    /// withdraws (`CellLifecycle::move_writer`), then `to` takes the database over, as the `Takeover` peer request this
    /// harness has no peer listener for would make it. Answers `to`'s verdict.
    pub async fn handoff(&self, db: Db, to: &Node) -> Result<Verdict> {
        match self.lifecycle().move_writer(db, to.writer_key()).await? {
            Outcome::Redirect { writer } if writer == to.writer_key() => {}
            other => return Err(unexpected("handoff", &other)),
        }
        to.agent.residency().wake(DatabaseId::from(db.0), WakeKind::Takeover).await
    }

    /// Moves `db`, bound to `name` in this node's pool, to `to`'s pool: this node ends it here with `to`'s pool as its
    /// successor (`move_db_out`), `to` adopts the `End` and binds `name` there (`adopt_moved`), and this node marks the
    /// old name moved, as the control plane's move drives the two pools.
    pub async fn move_to(&self, db: Db, name: &str, to: &Node) -> Result<()> {
        match self.lifecycle().move_db_out(db, &to.pool()).await? {
            Outcome::Elsewhere { pool } if pool == to.pool() => {}
            other => return Err(unexpected("move out", &other)),
        }
        match to.lifecycle().adopt_moved(name, &self.pool(), db).await? {
            Outcome::Done => {}
            other => return Err(unexpected("adopt", &other)),
        }
        self.lifecycle().mark_moved(name, &to.pool()).await.map(drop)
    }

    /// Drops `segment` under `coverage` through this node's log (IDEAL §0.1): K_S first, then the keepers' bytes.
    /// Refused, with nothing dropped, unless the segment is fenced, its database no longer needs it, and `coverage`
    /// verifies with `through >= E(segment)`.
    pub async fn drop_segment(&self, segment: &SegmentRef, coverage: &Checkpoint) -> WriteResult<()> {
        self.lifecycle().log().maintenance.drop_segment(segment, coverage).await
    }

    /// Reads `segment` from `from` through this node's log, as a reader of its records does.
    pub async fn read_segment(&self, segment: &SegmentRef, from: Lsn) -> ReadResult<()> {
        self.lifecycle().log().segments.read(segment, from, 1).await.map(|_| ())
    }

    /// Forces a root of `db` whose checkpoint covers the head, and returns that checkpoint's `through`. The served
    /// writer exposes no flush to the harness, so this parks `db`: the park cuts a root exact at the recovered end, drops
    /// every segment that root covers, and seals `Cold` on its checkpoint.
    pub async fn checkpoint(&self, db: Db) -> Result<Lsn> {
        self.park(db).await?;
        match self.head_version(db).await?.0 {
            Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) => Ok(through),
            other => Err(Anomaly::fault("rtdb.e2e/checkpoint", format!("the park left {other:?}"))),
        }
    }

    /// One fresh read of `docs` on this node, through the reader rule: the cut it answered at, `_id → v` of the rows
    /// `ids` names, and how many rows `docs` holds, all as of that cut and from the one view. A node that cannot
    /// confirm it covers every commit refuses (`NOT_HELD`).
    pub async fn fresh_read(&self, db: Db, ids: &[i64]) -> Result<(Lsn, BTreeMap<i64, String>, u64)> {
        let database = self.server.node().catalog().database(&catalog_name(DatabaseId::from(db.0)))?;
        let driver = database.serving();
        let files = driver.files();
        let read = driver.query().admit(ReadSelector::linearizable(), self.server.node().now(), &CancellationToken::new()).await?;
        let capture = read.open(&[docs()], std::sync::Arc::clone(files.engine_files())).await?;
        let ids = ids.iter().copied().map(EntityId::Integer).collect::<Vec<_>>();
        let (rows, total) = visible_rows::visible_rows(capture.partitions().first().read(), read.cut(), files.engine_files(), &docs(), &ids).await?;
        let rows = rows.into_iter().map(|(id, row)| match (id, row.get("v")) {
            (EntityId::Integer(id), Some(Value::Utf8(v))) => Ok((id, v.clone())),
            (id, _) => Err(Anomaly::fault("rtdb.e2e/row", format!("{id:?}: {row:?}"))),
        }).collect::<Result<_>>()?;
        Ok((Lsn(read.cut().basis.position()), rows, total))
    }

    /// Fires every PinExpiry timer of this node's pool once, whatever time the node's clock says: the timer itself
    /// judges expiry by witnessed time. Returns the databases whose timer settled (fired and was not re-armed).
    pub async fn pin_expiry(&self) -> Result<Vec<Db>> {
        let runner = self.agent.due_timers();
        let pool = self.pool();
        let registers = self.lifecycle().registers();
        let mut settled = Vec::new();
        for (shard, _) in registers.timers().shards(&pool).await? {
            for work in registers.timers().due(&pool, &shard, Millis::MAX, usize::MAX).await? {
                let marker = work.marker;
                if marker.kind != DueKind::PinExpiry { continue; }
                let Some(db) = marker.db() else { continue };
                runner.fire(&marker, now_millis()).await?;
                if !registers.timers().markers_of(&pool, &db.to_string()).await?.iter().any(|left| left.kind == DueKind::PinExpiry) {
                    settled.push(db);
                }
            }
        }
        Ok(settled)
    }

    /// Fires every Dispose timer of this node's pool once. Returns the databases whose timer settled: their disposal
    /// finished, so no Dispose marker of theirs is left.
    pub async fn dispose_due(&self) -> Result<Vec<Db>> {
        let runner = self.agent.due_timers();
        let pool = self.pool();
        let registers = self.lifecycle().registers();
        let mut settled = Vec::new();
        for (shard, _) in registers.timers().shards(&pool).await? {
            for work in registers.timers().due(&pool, &shard, Millis::MAX, usize::MAX).await? {
                let marker = work.marker;
                if marker.kind != DueKind::Dispose { continue; }
                let Some(db) = marker.db() else { continue };
                runner.fire(&marker, now_millis()).await?;
                if !registers.timers().markers_of(&pool, &db.to_string()).await?.iter().any(|left| left.kind == DueKind::Dispose) {
                    settled.push(db);
                }
            }
        }
        Ok(settled)
    }

    /// The lifecycle the control process's acts run through on this node.
    pub fn lifecycle(&self) -> &Arc<CellLifecycle> { self.agent.cell() }

    pub fn storage(&self) -> &DomainStorage { &self.storage }

    pub fn keyrings(&self) -> &Arc<UnitKeyrings> { &self.keyrings }

    /// Creates the database `name`, born parked.
    pub async fn create(&self, name: &str) -> Result<Db> {
        match self.lifecycle().create(name, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await? {
            Outcome::Created { db } => Ok(db),
            other => Err(unexpected("create", &other)),
        }
    }

    /// What a session for `db` is told when it reaches this node: the relay's wake verdict, which wakes a parked
    /// database, fails over one whose writer is silent, and otherwise redirects.
    pub async fn wake(&self, db: Db) -> Result<Verdict> { self.agent.residency().wake(DatabaseId::from(db.0), WakeKind::Demand).await }

    /// Wakes `db` here and opens a pgwire session on it, as a splice through ingress would.
    pub async fn session(&self, db: Db) -> Result<Session> {
        match self.wake(db).await? {
            Verdict::Accept { .. } => {}
            other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/not-accepted", format!("{other:?}"))),
        }
        Session::connect(self.pgwire, &catalog_name(DatabaseId::from(db.0))).await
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

    /// [`Node::put`] under the idempotency key `key`, as a client retrying one write sends it.
    pub async fn put_keyed(&self, db: Db, rows: &[(i64, &str)], key: [u8; 16]) -> Result<()> {
        self.transact(db, put_op(rows), key).await.map(drop)
    }

    /// Erases the `docs` entities `ids`, every version of them, as one transaction.
    pub async fn erase(&self, db: Db, ids: &[i64]) -> Result<()> {
        self.transact(db, Op::Erase { table: docs(), ids: ids.iter().copied().map(EntityId::Integer).collect(), permit_digest: None },
            uuid::Uuid::new_v4().into_bytes()).await.map(drop)
    }

    /// One erase-only submit as pool ingress sends it (data-api's adapter exchange, 8638548935): a serving writer is
    /// asked first, and asked again for erasure when the database answers `rtdb/suspended`; the erase of the `docs`
    /// entities `ids` then runs on the writer reached, held in use for it.
    pub async fn erase_through_ingress(&self, db: Db, ids: &[i64]) -> Result<()> {
        use rtdb_cell::agent::mover::{AdapterOrigin, AdapterWriter};
        let db_id = DatabaseId::from(db.0);
        let client = || AdapterOrigin::Client { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None };
        let mover = self.agent.mover();
        let target = match mover.adapter_writer(db_id, client(), WakeKind::Demand).await {
            Err(error) if error.code == rtdb_value::error::SUSPENDED => mover.adapter_writer(db_id, client(), WakeKind::Erasure).await?,
            other => other?,
        };
        let AdapterWriter::Local { catalog, hold } = target else {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/not-local", "The erase's writer is on another node"));
        };
        let op = Op::Erase { table: docs(), ids: ids.iter().copied().map(EntityId::Integer).collect(), permit_digest: None };
        let erased = self.transact_on(&catalog, op, uuid::Uuid::new_v4().into_bytes(), Vec::new()).await.map(drop);
        drop(hold);
        erased
    }

    async fn transact(&self, db: Db, op: Op, key: [u8; 16]) -> Result<Receipt> {
        self.transact_requiring(db, op, key, Vec::new()).await
    }

    async fn transact_requiring(&self, db: Db, op: Op, key: [u8; 16], require: Vec<String>) -> Result<Receipt> {
        match self.wake(db).await? {
            Verdict::Accept { .. } => {}
            other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/not-accepted", format!("{other:?}"))),
        }
        self.transact_on(&catalog_name(DatabaseId::from(db.0)), op, key, require).await
    }

    async fn transact_on(&self, catalog: &str, op: Op, key: [u8; 16], require: Vec<String>) -> Result<Receipt> {
        let database = self.server.node().catalog().database(catalog)?;
        let writer = database.serving().write();
        let request = Transact {
            request_digest: None,
            request_memory: None, anchor: Default::default(),
            key: key.to_vec(),
            require,
            window: Window::default(),
            guards: vec![],
            ops: vec![op],
            otherwise: vec![],
            requires: vec![],
        };
        writer.transact(request.into(), &CancellationToken::new()).await.map(rtdb_cell::database_handle::transaction::OrderedReceipt::into_kernel_receipt)
    }

    /// Declares the search index `name` over `docs.v`.
    pub async fn declare_search(&self, db: Db, name: &str) -> Result<()> {
        let definition = RankedIndexDefinition {
            columns: vec!["v".into()], kind: RankedIndexKind::Search { analyzer: "english_stop".into(), history: true },
        };
        let op = Op::Declare { table: docs(), change: Declaration::RankedIndex { name: name.into(), definition } };
        self.transact_requiring(db, op, uuid::Uuid::new_v4().into_bytes(), vec![RANKED_INDEX_DECLARATIONS.into()]).await.map(drop)
    }

    /// Waits until a root of `db` newer than `after` is in storage, and returns its `through`: the newest durable root.
    pub async fn root_past(&self, db: Db, after: Lsn) -> Result<Lsn> {
        for _ in 0..200 {
            if let Some(root) = self.storage.newest_root(db.0).await? && root.through > after {
                return Ok(root.through);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/no-root", format!("No root of {db} past {after:?} within 10s")))
    }

    /// How many search files the files of `docs` in `db` carry, as a linearizable read on this node sees them.
    pub async fn search_files(&self, db: Db) -> Result<usize> {
        let database = self.server.node().catalog().database(&catalog_name(DatabaseId::from(db.0)))?;
        let driver = database.serving();
        let read = driver.query().admit(ReadSelector::linearizable(), self.server.node().now(), &CancellationToken::new()).await?;
        let capture = read.open(&[docs()], std::sync::Arc::clone(driver.files().engine_files())).await?;
        let tries = capture.partitions().first().read().head().catalog().tries(&docs()).await?;
        Ok(tries.descriptors().iter()
            .map(|file| file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().is_some_and(|record| record.kind() == "search")).count())
            .sum())
    }

    /// Parks `db` if this node writes it.
    pub async fn park(&self, db: Db) -> Result<()> {
        match self.lifecycle().park(db).await? {
            Outcome::Done => Ok(()),
            other => Err(unexpected("park", &other)),
        }
    }

    /// The process dies: the keepers stop hearing from it, its agent stops renewing its member record and its
    /// listeners close. Nothing is released.
    pub async fn kill(mut self) {
        for member in self.keepers.members() {
            self.keepers.cut(self.me, member.keeper, true);
        }
        self.cancellation.cancel();
        self.server.shutdown();
        while self.tasks.join_next().await.is_some() {}
    }
}

fn docs() -> TableRef { TableRef::new("public", "docs") }

fn unexpected(act: &str, outcome: &Outcome) -> Anomaly {
    Anomaly::fault("rtdb.e2e/outcome", format!("{act} answered {outcome:?}"))
}

/// The members of `db`'s current segment, by keeper id.
pub async fn segment_members(log: &PoolLog, db: Db) -> Result<Vec<KeeperId>> {
    let head = log.database(db.0).head().await
        .map_err(|error| Anomaly::fault("rtdb.e2e/head", format!("{error:?}")))?;
    let segment = head.value.segment().ok_or_else(|| Anomaly::fault("rtdb.e2e/head", "The database is not awake"))?;
    Ok(segment.members().iter().map(|member| member.keeper).collect())
}

/// One pgwire session.
pub struct Session {
    client: tokio_postgres::Client,
    connection: tokio::task::JoinHandle<()>,
}

impl Session {
    async fn connect(address: std::net::SocketAddr, database: &str) -> Result<Self> {
        let config = format!("host={} port={} dbname={} user=xtdb", address.ip(), address.port(), database);
        let (client, connection) = tokio_postgres::connect(&config, tokio_postgres::NoTls).await
            .map_err(|error| {
                let message = error.as_db_error().map_or_else(|| error.to_string(), |refusal| refusal.message().to_owned());
                Anomaly::new(AnomalyCategory::Unavailable, PGWIRE_CONNECT, message)
            })?;
        let connection = tokio::spawn(async move { let _ = connection.await; });
        Ok(Self { client, connection })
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
                .ok_or_else(|| Anomaly::fault("rtdb.e2e/row", format!("{row:?}")))?;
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
    Anomaly::new(AnomalyCategory::Fault, "rtdb.e2e/sql", message)
}

pub fn rfc3339(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros).expect("a valid instant").to_rfc3339()
}

/// A fresh 32-byte nonce.
fn nonce() -> [u8; 32] {
    let mut nonce = [0; 32];
    nonce[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    nonce
}

/// The node's wall clock in milliseconds, as its timers read it.
fn now_millis() -> Millis { chrono::Utc::now().timestamp_millis() }

/// The wall clock in microseconds: the clock the databases stamp system time with.
pub fn now_micros() -> i64 { chrono::Utc::now().timestamp_micros() }

/// `rows` put into `docs` as one operation.
fn put_op(rows: &[(i64, &str)]) -> Op {
    let rows = rows.iter().map(|(id, v)| Row {
        id: EntityId::Integer(*id),
        valid: None,
        cells: StructFields::from([("v".into(), TxCell::Value(Value::Utf8((*v).into())))]),
    }).collect();
    Op::Put { table: docs(), rows, if_absent: false }
}

/// A system time strictly between the writes before and after it.
pub async fn cut() -> i64 {
    tokio::time::sleep(Duration::from_millis(20)).await;
    let at = now_micros();
    tokio::time::sleep(Duration::from_millis(20)).await;
    at
}
