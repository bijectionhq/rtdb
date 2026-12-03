//! RTDB Multi on Logkeeper, end to end in one process.
//!
//! A [`Cell`] is everything a cell's nodes share:
//! - Logkeeper's in-process keepers (real segment state machines behind a `KeeperPort`), six of them over three zones;
//! - the head registers and the directory registers (`route/`, `name/`, `member/`, `due/`), in memory;
//! - the storage domain's objects, in one in-memory object store standing in for S3;
//! - the domain's key media (the key service, the key home and a local KMS key) as key files in a temporary directory.
//!
//! A [`Node`] is one `rtdb-multi node` process as `rtdb_multi::process::start_node` assembles it, minus the peer
//! listener and ingress: the serving engine with its pgwire listener, the agent over the cell's log tier, and its own
//! storage domain opened over the cell's shared media. Tests reach databases through the agent's lifecycle (the
//! control process's acts), write through the serving driver `rtdb.v1.Transact` calls (SQL DML is refused on a multi
//! database), and read through pgwire on the node that writes them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_columnar::MemoryBudget;
use rtdb_db::{ColdImage, DomainOptions, DomainStorage, KeyHomeLineageSecrets, MultiDatabase};
use rtdb_directory::{ConditionalStore, Db, Expect, FileStore, Pool, Put, Registers};
use rtdb_identity::{FakeAuthority, NodeIdentity, Scope, Standing, Subject, SystemClock};
use rtdb_logkeeper::log::logkeeper::{self, Condition, KeeperPort, LogConfig, LogTier, MemoryKeepers, RegisterError, RegisterStore, Tag};
use rtdb_logkeeper::log::{BoxFuture, CellId, KeeperId, Log, LogLimits, Lsn, PoolId};
use rtdb_multi::agent::{Agent, AgentOptions, AgentParts, Residences};
use rtdb_multi::cell::Logs;
use rtdb_multi::cell::lifecycle::{CellLifecycle, Outcome};
use rtdb_multi::format_gate::PoolFormatGate;
use rtdb_multi::peer::{LineageDbId, Verdict, catalog_name};
use rtdb_multi::residence::MemberWorkers;
use rtdb_server::config::NodeConfiguration;
use rtdb_server::{PlacedOptions, ServerDriver, ServerHandle};
use rtdb_storage::MemoryStore;
use rtdb_storage::sealing::keyrings::UnitKeyrings;
use rtdb_tx::transact::{Cell as TxCell, Op, Row, Transact, Window};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Result, StructFields, TableRef, Timestamp, Value};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

// M4 plan: harness hooks the planned scenarios in `tests/scenarios.rs` need (none exists yet).
// - Head with version: `Node::head_version(db) -> (Head, HeadVersion)`, from `log.head(db)`, so steps assert "v=N".
// - Key home: `Cell::segment_key(segment) -> Option<Bytes>`, a raw read of `keys/e2e/seg/<segment>`, to assert K_S
//   exists or is deleted; and `Cell::segment_keys()` listing every `keys/e2e/seg/` entry.
// - Keeper bytes: `Cell::keepers().stored(keeper, segment)` returning the sealed records a keeper still holds, so a
//   test shows they are ciphertext (no plaintext row appears) and open under no key after a drop.
// - Witnessed time: `Cell::advance_witness(by)`, moving the time keepers witness (`LogApi::witness`) independently of
//   the nodes' wall clocks, and a run-once `Node::pin_expiry()` that reports what it collected.
// - Segment roll: `LogConfig` overrides for D_SEG and the per-K_S encryption bound, and `Node::checkpoint(db)` forcing
//   a flush that publishes a checkpoint; `Node::drop_segment(db, segment, checkpoint)` surfacing the drop's refusal.
// - Pools: `Cell::start_node_in(pool)` for a second pool, `Node::move_to(db, pool)` and `Node::handoff(db, to)`, and a
//   redirect probe on the old node.
// - Identity: `FakeAuthority` issuing a certificate for {cell, pool, node} with a chosen pool, and a raw keeper request
//   signed with a given writer key under it, to observe `NotInScope`; issue refusals for the reserved names `keepers`
//   and `control`.
// - Admission: an admission budget knob and a probe of which wakes were admitted or deferred per founder lineage.
// - Fresh reads: `Session::fresh_commit()` returning the commit a fresh read answered at.

pub const CELL: &str = "cell";
pub const POOL: &str = "pool";
pub const DOMAIN: &str = "e2e";

/// The keepers' writer silence `q`.
pub const Q: Duration = Duration::from_millis(1000);

/// How long a node's member record outlives its last renewal: a killed node stops counting as alive after this.
pub const MEMBER_TTL: Duration = Duration::from_secs(2);

const LIMITS: LogLimits = LogLimits {
    quiet_ms: 1000, quota_bytes: 1 << 30, max_record_bytes: 1 << 20, db_log: rtdb_logkeeper::LogId(9),
};

const ALLOCATION_LIMIT: usize = 512 << 20;

/// What a cell's nodes share. Passive: nodes act on it, it acts on nothing.
pub struct Cell {
    keepers: MemoryKeepers,
    registers: Registers,
    authority: Arc<FakeAuthority>,
    /// The storage domain's objects: the S3 bucket every node of the pool opens.
    objects: Arc<MemoryStore>,
    /// The domain's key media as `domainStorage.keyService.files` lays them out: the key service's two media, the key
    /// home's two key buckets and its local KMS key, and the native node's lineage store.
    key_files: tempdir::Dir,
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
        let keepers = MemoryKeepers::new(6, 3, LIMITS.quiet_ms);
        Self {
            keepers,
            registers: Registers::new(Arc::new(FileStore::in_memory())),
            authority: FakeAuthority::new(Arc::new(SystemClock), Duration::from_secs(3600)).expect("a fake cell CA"),
            objects: Arc::new(MemoryStore::default()),
            key_files: tempdir::Dir::new(),
        }
    }

    pub fn keepers(&self) -> &MemoryKeepers { &self.keepers }

    pub fn registers(&self) -> &Registers { &self.registers }

    /// The storage domain's object store, as S3 holds it.
    pub fn objects(&self) -> &Arc<MemoryStore> { &self.objects }

    fn pool() -> Pool { Pool::new(POOL) }

    /// Starts one node of the cell's one pool.
    pub async fn start_node(&self) -> Result<Node> {
        let subject = Subject {
            node: rtdb_identity::NodeId(uuid::Uuid::new_v4()),
            scope: Scope::new(CELL, POOL)?,
        };
        let identity = NodeIdentity::obtain(&self.authority.caller(subject), self.authority.trust(), SystemTime::now()).await?;
        let me = identity.key().digest();
        let cell = CellId::new(CELL).expect("a valid cell name");
        let pool = PoolId::new(POOL).expect("a valid pool name");
        let port: Arc<dyn KeeperPort> =
            self.keepers.port(me, rtdb_logkeeper::log::NodeId(identity.node().0.as_u128()), cell.clone(), pool);
        let mut config = LogConfig::new(Q);
        config.call_timeout = Duration::from_millis(300);
        config.retries = 1;
        config.fresh_deadline = Duration::from_secs(3);
        let (home, kms) = self.key_home().await?;
        let segment_keys = Arc::new(keyhome::SegmentKeys::new(home, kms));
        let tier = LogTier::new(port, Arc::new(HeadRegisters(Arc::clone(self.registers.store()))), self.keepers.members(), cell, LIMITS, config,
            self.keepers.identities(), segment_keys)
            .map_err(|error| Anomaly::fault("rtdb.e2e/log-tier", error.to_string()))?;
        let logs = Arc::new(TierLogs(tier));

        // `bucket` is never opened: this harness opens the domain's objects itself, over the cell's object store.
        let yaml = format!(
            "server: {{port: 0}}\nflightSql: null\nhealthz: null\ncompactor: {{threads: 0}}\n\
             domainStorage: {{bucket: unused, domain: {DOMAIN}, keyService: {{files: '{}'}}}}",
            self.key_files.0.display(),
        );
        let configuration = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false)?;
        let memory = MemoryBudget::new(configuration.node_options(ALLOCATION_LIMIT)?.execution_memory_bytes);
        let placed = PlacedOptions { decision_clock: None, capabilities: None, flight_peer: None, exact_replicas: None };
        let (server, driver) = Box::pin(ServerDriver::open_placed_application(configuration, ALLOCATION_LIMIT, Arc::clone(&memory), placed)).await?;
        let node_id = identity.node().to_string();
        let pool = Self::pool();
        let workers = MemberWorkers::new(self.registers.clone(), pool.clone());
        let gate = PoolFormatGate::new(self.registers.clone(), pool.clone(), rtdb_directory::NodeId::new(node_id.clone()), Arc::clone(&workers));
        let (storage, keyrings) = self.domain_storage(&memory).await?;
        let storage = storage
            .with_obligation_sink(Agent::timer_sink(self.registers.clone(), pool, &node_id))
            .with_format_gate(gate);
        let pgwire = server.primary_pgwire().ok_or_else(|| Anomaly::fault("rtdb.e2e/pgwire", "The node has no pgwire listener"))?.address();
        let (_standing, standing) = watch::channel(Standing::Serving { not_after: identity.not_after() });
        let agent = Agent::new(AgentParts {
            identity: identity.clone(),
            registers: self.registers.clone(),
            logs,
            residences: Arc::new(DomainResidences { storage: storage.clone(), workers }),
            node: server.node().clone(),
            // No peer listener: a planned move's dial to this address fails, and the database fails over after `q`.
            addr: "127.0.0.1:9".into(),
            standing,
            options: AgentOptions { park_after: None, member_ttl: MEMBER_TTL, timers_every: Duration::from_millis(500), ..AgentOptions::default() },
        })?;
        let cancellation = CancellationToken::new();
        let mut tasks = JoinSet::new();
        tasks.spawn(driver.run());
        {
            let agent = Arc::clone(&agent);
            let cancellation = cancellation.clone();
            tasks.spawn(async move { agent.run(cancellation).await; Ok(()) });
        }
        Ok(Node { identity, me, storage, keyrings, agent, server, pgwire, cancellation, tasks, keepers: self.keepers.clone(), _standing })
    }

    /// The node's own opening of the pool's storage domain over the cell's shared media, as
    /// `rtdb_server::multi::domain_storage` opens it over S3, the key buckets and KMS.
    async fn domain_storage(&self, memory: &Arc<MemoryBudget>) -> Result<(DomainStorage, Arc<UnitKeyrings>)> {
        let domain = rtdb_crypt::StorageDomain::new(DOMAIN)?;
        let store: Arc<dyn rtdb_storage::ObjectStore> = self.objects.clone();
        let keys = rtdb_crypt::BucketKeyService::files(domain.clone(), self.key_files.0.clone()).await?;
        let (home, kms) = self.key_home().await?;
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(keyhome::LineageSecrets::new(Arc::clone(&home), Arc::clone(&kms)))));
        let lineage_secrets = Arc::new(KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages())));
        let clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(|| Timestamp(chrono::Utc::now().timestamp_micros()));
        let options = DomainOptions {
            drift_micros: 1_000,
            limits: rtdb_index::catalog::pressure::Limits { unpublished_bytes: 64 << 20, l0_files_per_table: 64 },
            fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
            // Every acknowledged batch is due a flush at once, so roots follow writes closely.
            flush_max_age: Duration::ZERO,
            cache_bytes: 16 << 20,
            memory: memory.scope(),
            buffer_bytes: 16 << 20,
            clock,
            disposal_pace: Duration::from_secs(60),
            artefact_kinds: rtdb_node::default_artefact_kinds(rtdb_node::SearchFileFormat::default()),
            read_cache: None,
            plaintext_cache: None,
            lineage_secrets,
            erase_backlog: rtdb_db::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: rtdb_db::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: rtdb_db::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: rtdb_db::DEFAULT_ADAPTER_RECEIPT_RETENTION,
        };
        Ok((DomainStorage::new(domain, store, Arc::new(keys), Arc::clone(&keyrings), options)?, keyrings))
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

/// One node's log tier as the agent's [`Logs`].
struct TierLogs(LogTier);

impl Logs for TierLogs {
    fn of(&self, pool: &Pool) -> Result<Arc<dyn Log>> {
        let pool = PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.e2e/pool", "not a pool name"))?;
        Ok(self.0.log(&pool).map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/log-tier", error.to_string()))? as Arc<dyn Log>)
    }
}

/// Logkeeper's head registers, `head/<pool>/<hh>/<db>`, beside the directory's own registers on the cell's registers
/// store, as `rtdb_multi::cell::LogkeeperLogs` keeps them.
struct HeadRegisters(Arc<dyn ConditionalStore>);

fn register_error(error: Anomaly) -> RegisterError {
    if error.code == rtdb_directory::OUTCOME_UNKNOWN {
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
            let held = self.0.get(key).await.map_err(register_error)?;
            Ok(held.map(|(bytes, tag)| (bytes::Bytes::from(bytes), Tag(tag.0))))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: bytes::Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => Expect::Absent,
                Condition::Matches(tag) => Expect::Tag(rtdb_directory::Tag(tag.0)),
            };
            match self.0.put(key, bytes.to_vec(), expect).await.map_err(register_error)? {
                Put::Applied(tag) => Ok(Tag(tag.0)),
                Put::Conflict => Err(RegisterError::Lost),
            }
        })
    }
}

/// The node's residences over its own opening of the storage domain, as `rtdb_multi::residence::residences` builds them.
struct DomainResidences {
    storage: DomainStorage,
    workers: Arc<MemberWorkers>,
}

#[async_trait::async_trait]
impl Residences for DomainResidences {
    async fn residence(&self, db_id: LineageDbId) -> Result<MultiDatabase> { self.storage.residence(db_id.0).await }
    async fn scratch(&self, db_id: LineageDbId) -> Result<MultiDatabase> { self.storage.scratch(db_id.0).await }
    async fn dispose(&self, db_id: LineageDbId) -> Result<()> { self.storage.dispose(db_id.0).await }
    async fn newest_root(&self, db_id: LineageDbId) -> Result<Option<ColdImage>> { self.storage.newest_root(db_id.0).await }
    fn storage(&self) -> &DomainStorage { &self.storage }
    fn workers(&self) -> Option<Arc<MemberWorkers>> { Some(Arc::clone(&self.workers)) }
}

/// One running node. Active: its agent and serving engine run on their own tasks until [`Node::kill`].
pub struct Node {
    identity: NodeIdentity,
    me: [u8; 32],
    storage: DomainStorage,
    /// The node's opening of the domain's keyrings: what unseals a stored unit.
    keyrings: Arc<UnitKeyrings>,
    agent: Arc<Agent>,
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

    /// The lifecycle the control process's acts run through on this node.
    pub fn lifecycle(&self) -> &Arc<CellLifecycle> { self.agent.cell() }

    pub fn storage(&self) -> &DomainStorage { &self.storage }

    pub fn keyrings(&self) -> &Arc<UnitKeyrings> { &self.keyrings }

    /// Creates the database `name`, born parked.
    pub async fn create(&self, name: &str) -> Result<Db> {
        match self.lifecycle().create(name, rtdb_db::DEFAULT_HISTORY_WINDOW).await? {
            Outcome::Created { db } => Ok(db),
            other => Err(unexpected("create", &other)),
        }
    }

    /// What a session for `db` is told when it reaches this node: the relay's activation, which wakes a parked
    /// database, fails over one whose writer is silent, and otherwise redirects.
    pub async fn activate(&self, db: Db) -> Result<Verdict> { self.agent.activate_verdict(LineageDbId(db.0)).await }

    /// Activates `db` here and opens a pgwire session on it, as a splice through ingress would.
    pub async fn session(&self, db: Db) -> Result<Session> {
        match self.activate(db).await? {
            Verdict::Accept { .. } => {}
            other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/not-accepted", format!("{other:?}"))),
        }
        Session::connect(self.pgwire, &catalog_name(LineageDbId(db.0))).await
    }

    /// Puts `rows` into `docs` as one transaction through `rtdb.v1.Transact`'s serving call, once `db` is activated
    /// here. Returns once the write is acknowledged.
    pub async fn put(&self, db: Db, rows: &[(i64, &str)]) -> Result<()> {
        let rows = rows.iter().map(|(id, v)| Row {
            id: EntityId::Integer(*id),
            valid: None,
            custody_group: None,
            protected_columns: Vec::new(),
            custody_payload: None,
            cells: StructFields::from([("v".into(), TxCell::Value(Value::Utf8((*v).into())))]),
        }).collect();
        self.transact(db, Op::Put { table: docs(), rows, if_absent: false }).await
    }

    /// Erases the `docs` entities `ids`, every version of them, as one transaction.
    pub async fn erase(&self, db: Db, ids: &[i64]) -> Result<()> {
        self.transact(db, Op::Erase { table: docs(), ids: ids.iter().copied().map(EntityId::Integer).collect(), permit_digest: None }).await
    }

    async fn transact(&self, db: Db, op: Op) -> Result<()> {
        match self.activate(db).await? {
            Verdict::Accept { .. } => {}
            other => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/not-accepted", format!("{other:?}"))),
        }
        let database = self.server.node().catalog().database(&catalog_name(LineageDbId(db.0)))?;
        let driver = database.serving_driver().ok_or_else(|| Anomaly::fault("rtdb.e2e/no-driver", "A placed database serves through a driver"))?;
        let request = Transact {
            custody_request_digest: None,
            request_memory: None,
            key: uuid::Uuid::new_v4().as_bytes().to_vec(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            ops: vec![op],
            otherwise: vec![],
            requires: vec![],
        };
        driver.transact(request, &CancellationToken::new()).await.map(drop)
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
pub async fn segment_members(log: &Arc<dyn Log>, db: Db) -> Result<Vec<KeeperId>> {
    let head = log.head(rtdb_logkeeper::log::DbId(db.0)).await
        .map_err(|error| Anomaly::fault("rtdb.e2e/head", format!("{error:?}")))?;
    let segment = head.head.segment().ok_or_else(|| Anomaly::fault("rtdb.e2e/head", "The database is not awake"))?;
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
            .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.e2e/pgwire", error.to_string()))?;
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

/// The wall clock in microseconds: the clock the databases stamp system time with.
pub fn now_micros() -> i64 { chrono::Utc::now().timestamp_micros() }

/// A system time strictly between the writes before and after it.
pub async fn cut() -> i64 {
    tokio::time::sleep(Duration::from_millis(20)).await;
    let at = now_micros();
    tokio::time::sleep(Duration::from_millis(20)).await;
    at
}
