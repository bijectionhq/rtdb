#![recursion_limit = "256"]

//! Antithesis-style mid-run Copy-on-Write (CoW) multiverse tree explorer for the distributed
//! `rtdb-host` cluster simulator.
//!
//! Snapshots live distributed cluster state mid-run via [`support::CellMedia::fork_snapshot`]
//! (6 live `SimKeeperStore`s + `SimDisk` durable/unflushed WAL tails, `MemoryBlobStore` sealed
//! objects, `RegisterSpace` cell metadata, `KeyHome` buckets, `LocalKeyService`, `FaultPlan`,
//! `LinearizabilityOracle`, and paired `MemoryDatabase::fork_snapshot()` — **zero replay from
//! step 0**) and recursively branches divergent distributed fault timelines (Depth 1 -> 3+).
//!
//! Guided by:
//! - Rarity-weighted compound distributed features (`DistFeature`)
//! - 64 KiB AFL++-style `EdgeBitmap` (semantic distributed transitions + opt-in LLVM `sancov`)
//! - `ExtremityTracker` numeric watermarks (max branch depth, pending WAL tail, clock skew,
//!   uncollected tombstones, retries, SimDisk crashes)
//! - Surgical `FaultMutation` schedules (`CrashBeforeFsync`, `DropCommitAck`,
//!   `DelayQuorumPastLease`, `PartitionDuringRepair`, `BitflipUnflushedTail`, `FlipBuggifySite`,
//!   `RandomDiverge`)
//! - Persistent JSON frontier corpus (`RTDB_VOPR_FRONTIER_FILE`) and deterministic
//!   `shrink_lineage` minimization.

include!("../../host/tests/support/allocator.rs");

#[path = "../../host/tests/support/history_law.rs"]
mod history_law;
#[path = "../../host/tests/support/mod.rs"]
mod support;
#[path = "../../host/tests/support/backoff.rs"]
mod backoff;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, Instant as WallInstant},
};

use logkeeper_contract::effects::{Skew, WallTime};
use rtdb_auth::{AccountIncarnation, AuthConfig, ROOT_USERNAME};
use rtdb_columnar::read_value;
use rtdb_effects::{
    buggify::{BuggifyConfig, BuggifyGuard, BuggifyReport, BuggifySweepStats},
    deterministic::{
        CallFault, CallPolicy, DEFAULT_EPOCH, FaultPlan, ProcessIdentity, Seed, SiteFilter,
        StreamPolicy, TraceKind, TraceOutcome,
    },
    guidance::{
        BranchLineage, BranchStep, EdgeBitmap, ExtremityTracker, FRONTIER_CORPUS_VERSION,
        FaultMutation, FrontierCorpus, FrontierRecord, METRIC_MAX_BRANCH_DEPTH,
        METRIC_MAX_PENDING_WAL_TAIL, METRIC_MAX_RETRIES, METRIC_MAX_SIMDISK_CRASHES,
        METRIC_MAX_SKEW_MICROS, METRIC_MAX_UNCOLLECTED_TOMBSTONES, SemanticHasher, StateDeduper,
        log2_bucket, sancov_is_compiled, sancov_reset, sancov_snapshot_into, shrink_lineage,
    },
};
use rtdb_host::{
    assemble::assemble,
    config::NodeConfiguration,
    driver::HostExit,
    handle::HostHandle,
    spec::{ControlSections, NodeSections, ProcessSpec, Role},
};
use rtdb_log::memory::{KeeperMedia, SimDiskFaults, SimDiskStats};
use rtdb_session::{
    session::{AccessSettings, ReadWriteSettings, TransactionSettings},
    txn::ClientKey,
};
use rtdb_store::register::{Db, Pool};
use rtdb_tx::TxOp;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue},
    submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term},
};
use rtdb_typed_memory::memory::MemoryDatabase;
use rtdb_value::{
    coord::{DatabaseId, LogId},
    error::{Anomaly, Code, ConflictKind, Kind, OutcomeEffect, UnavailableKind},
    labels::DecisionVisibility,
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
    value::Value,
};
use support::CellMedia;

const FRONTIER_ENV_VAR: &str = "RTDB_VOPR_FRONTIER_FILE";
const DEFAULT_MAX_DEPTH: u32 = 3;
const MAX_FRONTIER: usize = 16;
const DIST_FEATURE_COUNT: usize = 10;
const DIST_RARE_START: usize = 5;

const DIST_FEATURE_NAMES: [&str; DIST_FEATURE_COUNT] = [
    "failover_during_pending_wal_tail",
    "unfsynced_keeper_crash_and_stale_epoch_fence",
    "partition_heal_with_concurrent_compaction_and_erasure",
    "simdisk_bitflip_and_corrupt_tail_rejection",
    "split_quorum_write_retry_linearizability",
    "compound_crash_lose_ack_and_failover_settlement",
    "compound_skew_fence_and_bitemporal_monotonicity",
    "compound_deep_multi_failover_erasure_and_conservation",
    "compound_corrupt_storage_fail_closed_then_heal",
    "compound_triple_depth_fault_cascade_convergence",
];

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DistFeature {
    FailoverDuringPendingWalTail = 0,
    UnfsyncedKeeperCrashAndStaleEpochFence = 1,
    PartitionHealWithConcurrentCompactionAndErasure = 2,
    SimdiskBitflipAndCorruptTailRejection = 3,
    SplitQuorumWriteRetryLinearizability = 4,
    CompoundCrashLoseAckAndFailoverSettlement = 5,
    CompoundSkewFenceAndBitemporalMonotonicity = 6,
    CompoundDeepMultiFailoverErasureAndConservation = 7,
    CompoundCorruptStorageFailClosedThenHeal = 8,
    CompoundTripleDepthFaultCascadeConvergence = 9,
}

impl DistFeature {
    #[inline]
    const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }
}

#[derive(Clone, Copy, Debug)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[inline]
    fn range_u64(&mut self, lo: u64, hi: u64) -> u64 {
        lo + (self.next_u64() % (hi - lo + 1))
    }

    #[inline]
    fn range_i64(&mut self, lo: i64, hi: i64) -> i64 {
        let span = (hi - lo) as u64;
        lo + (self.next_u64() % (span + 1)) as i64
    }
}

#[inline]
fn fnv_mix(mut hash: u64, value: u64) -> u64 {
    hash ^= value;
    hash.wrapping_mul(0x0000_0100_0000_01b3)
}

fn engine_configuration() -> NodeConfiguration {
    static ENGINE: OnceLock<NodeConfiguration> = OnceLock::new();
    let mut configuration = ENGINE
        .get_or_init(|| {
            let yaml = rtdb_host::config::yaml::parse_yaml(
                "nodeId: simtree\ncompactor: {threads: 0}",
            )
            .unwrap();
            let mut configuration =
                NodeConfiguration::from_engine(yaml, std::time::UNIX_EPOCH).unwrap();
            configuration.pgwire = None;
            configuration.grpc = None;
            configuration
        })
        .clone();
    let id = uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
    configuration.node_id = id.to_string()[..8].to_owned();
    configuration
}

fn sim_incarnation() -> AccountIncarnation {
    AccountIncarnation::new([1; 16]).unwrap()
}

/// One account with every right the bursts use. The single root user may not erase.
fn sim_auth() -> AuthConfig {
    use rtdb_auth::{LocalAccount, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
    // The bcrypt hash of "fixture-password".
    let password = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::Erase);
    let grant = PolicyGrant::rights(rights).with_control().unwrap();
    AuthConfig::UserList {
        users: [(ROOT_USERNAME.to_owned(), LocalAccount::new(password, sim_incarnation()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [(ROOT_USERNAME.to_owned(), [("*".to_owned(), grant)].into())].into(),
    }
}

const NODE_ALLOCATION: usize = 256 << 20;

fn node_memory(configuration: &NodeConfiguration) -> Arc<rtdb_budget::memory::MemoryBudget> {
    static BYTES: OnceLock<usize> = OnceLock::new();
    let bytes = BYTES.get_or_init(|| {
        configuration
            .node_options(NODE_ALLOCATION)
            .unwrap()
            .execution_memory_bytes
    });
    rtdb_budget::memory::MemoryBudget::new(*bytes)
}

fn sim_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf, zone: &str) -> ProcessSpec {
    let mut configuration = engine_configuration();
    configuration.auth = sim_auth();
    let memory = node_memory(&configuration);
    let mut agent = rtdb_cell::agent::AgentOptions::default();
    agent.zone = zone.to_owned();
    agent.member_ttl = Duration::from_secs(6);
    agent.job_every = Duration::from_secs(4);
    ProcessSpec {
        probe: None,
        role: Role::Node(NodeSections {
            configuration,
            allocation_limit_bytes: NODE_ALLOCATION,
            memory,
            limits: cell.limits(),
            scale: rtdb_log::keeper::Scale::default(),
            peer: "127.0.0.1:0".parse().unwrap(),
            client: "127.0.0.1:0".parse().unwrap(),
            local: None,
            advertise_host: None,
            cache_dir,
            local_compaction: true,
            drain_within: Duration::from_secs(5),
            agent,
            history_policy: rtdb_cell_records::records::HistoryPolicy::default(),
            pool_class: None,
            max_nodes: None,
            follower_read_target: None,
        }),
    }
}

fn sim_control_spec(seed: u64, with_genesis: bool) -> ProcessSpec {
    use rtdb_cell::lifecycle::desk::{GenesisCreator, GenesisDatabase};
    const BASE: u128 = 0x5173_0000_0000;
    let genesis_databases = if with_genesis {
        vec![GenesisDatabase {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            access: GenesisCreator::for_account(
                ROOT_USERNAME,
                sim_incarnation(),
            ),
            name: rtdb_cell_records::name::DatabaseName::parse("simdb").unwrap(),
            database_id: Db(uuid::Uuid::from_u128(BASE + u128::from(seed))),
            pool: Pool::new("pool-a"),
            stale_work_bound_micros: None,
            tenant_grants: None,
            explicit_ceilings: Default::default(),
        }]
    } else {
        Vec::new()
    };
    ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(),
            operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases,
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            configured_access: sim_auth(),
            modules: Vec::new(),
        }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CommittedWrite {
    key: i64,
    value: String,
    version: u64,
    system_time: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedRead {
    reader: String,
    min_known_version: u64,
    min_known_time: Timestamp,
    cut_version: u64,
    cut_system_time: Timestamp,
    rows: BTreeMap<i64, String>,
}

impl ObservedRead {
    fn law(&self) -> history_law::CutObservation<'_> {
        history_law::CutObservation {
            reader: &self.reader,
            floor_version: self.min_known_version,
            floor_time: self.min_known_time.0,
            cut_version: self.cut_version,
            cut_time: self.cut_system_time.0,
            rows: &self.rows,
        }
    }
}

#[derive(Clone, Default)]
struct LinearizabilityOracle {
    writes: Vec<CommittedWrite>,
    reads: Vec<ObservedRead>,
    in_doubt_values: BTreeMap<i64, BTreeSet<String>>,
}

impl LinearizabilityOracle {
    fn record_write(&mut self, write: CommittedWrite) {
        self.writes.push(write);
    }

    fn record_in_doubt(&mut self, key: i64, value: String) {
        self.in_doubt_values.entry(key).or_default().insert(value);
    }

    fn record_read(&mut self, read: ObservedRead) {
        self.reads.push(read);
    }

    fn latest_committed(&self) -> (u64, Timestamp) {
        self.writes
            .iter()
            .max_by_key(|w| w.version)
            .map_or((0, Timestamp::MIN), |w| (w.version, w.system_time))
    }

    fn verify_strict(&self, label: &str, final_read: &ObservedRead) {
        let receipts: Vec<history_law::Receipt> = self
            .writes
            .iter()
            .map(|w| history_law::Receipt {
                key: w.key,
                value: w.value.clone(),
                version: w.version,
                time: w.system_time.0,
            })
            .collect();
        let law = history_law::Linearized {
            receipts: &receipts,
            in_doubt: &self.in_doubt_values,
            reads: self.reads.iter().map(ObservedRead::law).collect(),
            final_read: final_read.law(),
        };
        if let Err(violation) = law.judge() {
            panic!("{label}: linearizability violation: {violation}");
        }
    }
}

fn shadow_table() -> &'static TableName {
    static TABLE: OnceLock<TableName> = OnceLock::new();
    TABLE.get_or_init(|| TableName::new("app", "shadow_docs").unwrap())
}

fn shadow_retry_key(seq: u64) -> RetryIdentity {
    let mut payload = [0u8; 16];
    payload[..8].copy_from_slice(b"simtree!");
    payload[8..].copy_from_slice(&seq.to_be_bytes());
    RetryIdentity::perpetual(payload).unwrap()
}

fn create_typed_shadow(seed: u64) -> MemoryDatabase {
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(b"simshdw!");
    id[8..].copy_from_slice(&seed.to_be_bytes());
    let mut db = MemoryDatabase::create(id, [7; 32]);
    let req = Submit {
        fence_lineage: None,
        blinding: None,
        database_id: LogId::of(DatabaseId(id)).bytes(),
        retry_key: shadow_retry_key(1),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![Mutation::Define(TableDef {
            table: shadow_table().clone(),
            columns: vec![ColumnDef {
                name: "val".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
        })],
    };
    let ev = db
        .submit(&req, [3; 32], &DecisionVisibility::unrestricted(), Timestamp(1))
        .expect("shadow schema init");
    assert!(matches!(ev, Evidence::Applied { .. }));
    db
}

fn shadow_put(db: &mut MemoryDatabase, seq: u64, key: i64, val: &str, unit_tag: &str, ts: i64) {
    let db_id = db.cut().basis.database_id();
    let req = Submit {
        fence_lineage: None,
        blinding: None,
        database_id: LogId::of(DatabaseId(db_id)).bytes(),
        retry_key: shadow_retry_key(seq),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![Mutation::Put {
            table: shadow_table().clone(),
            row: PutRow {
                place: b"p0".to_vec(),
                id: key.to_be_bytes().to_vec(),
                units: BTreeSet::from([unit_tag.as_bytes().to_vec()]),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: BTreeMap::from([("val".to_owned(), Term::Value(TypedValue::Utf8(val.to_owned())))]),
                bound_debits: Default::default(),
            },
        }],
    };
    let ev = db
        .submit(
            &req,
            [3; 32],
            &DecisionVisibility::unrestricted(),
            Timestamp(ts.max(2)),
        )
        .expect("shadow put");
    assert!(matches!(ev, Evidence::Applied { .. }));
}

fn shadow_erase(db: &mut MemoryDatabase, seq: u64, unit_tag: &str, ts: i64) {
    let db_id = db.cut().basis.database_id();
    let req = Submit {
        fence_lineage: None,
        blinding: None,
        database_id: LogId::of(DatabaseId(db_id)).bytes(),
        retry_key: shadow_retry_key(seq),
        guards: Vec::new(),
        alternative: None,
        within: None,
        ops: vec![Mutation::Erase(EraseUnits {
            units: BTreeSet::from([unit_tag.as_bytes().to_vec()]),
            permit: [1; 32],
            hold: None,
            requested_at: None,
        })],
    };
    let ev = db
        .submit(
            &req,
            [3; 32],
            &DecisionVisibility::unrestricted(),
            Timestamp(ts.max(2)),
        )
        .expect("shadow erase");
    assert!(matches!(ev, Evidence::Applied { .. }));
}

async fn try_open_session(
    handle: &HostHandle,
    db_name: &str,
    catalog: &str,
    effects: &rtdb_effects::Effects,
) -> std::result::Result<
    (
        rtdb_session::session::Session,
        Option<rtdb_host::handle::Attachment>,
    ),
    Anomaly,
> {
    let server = handle.server().expect("node server");
    let principal = server
        .authenticator()
        .verify_password(ROOT_USERNAME, "fixture-password")
        .await
        .unwrap();
    let configure = |mut session: rtdb_session::session::Session| {
        let _ = session
            .state_mut()
            .set_parameter("statement_timeout", Some("5s".into()));
        session
    };
    match server.node().session(catalog, Arc::clone(&principal)) {
        Ok(session) => return Ok((configure(session), None)),
        Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => {}
        Err(err) => return Err(err),
    }
    for delay_ms in [15u64, 30, 60, 120] {
        effects
            .monotonic()
            .sleep(Duration::from_millis(delay_ms))
            .await;
        match server.node().session(catalog, Arc::clone(&principal)) {
            Ok(session) => return Ok((configure(session), None)),
            Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => {}
            Err(err) => return Err(err),
        }
    }
    match Box::pin(handle.attach(db_name)).await {
        Ok(attachment) => {
            let attached_catalog = attachment.catalog().to_owned();
            server
                .node()
                .session(&attached_catalog, Arc::clone(&principal))
                .map(|session| (configure(session), Some(attachment)))
        }
        Err(err) => Err(err),
    }
}

fn write_key(name: &str, effects: &rtdb_effects::Effects) -> ClientKey {
    let mut nonce = [0u8; 56];
    let bytes = name.as_bytes();
    let len = bytes.len().min(56);
    nonce[..len].copy_from_slice(&bytes[..len]);
    ClientKey::until(
        Timestamp(effects.wall().now().as_micros().saturating_add(2_400_000_000)),
        &nonce,
    )
    .unwrap()
}

/// Whether the key already names a recorded transaction whose body can no longer be compared: no retry of it settles.
fn is_spent_key(err: &Anomaly) -> bool {
    matches!(err.kind, Kind::Conflict(ConflictKind::RetryUnverifiable { .. }))
}

async fn execute_keyed_ops(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    statements: &[&str],
    effects: &rtdb_effects::Effects,
    max_attempts: u64,
) -> (std::result::Result<(u64, Timestamp), Anomaly>, u64) {
    let settings = TransactionSettings {
        access: Some(AccessSettings::ReadWrite(ReadWriteSettings {
            key: Some(key.clone()),
            ..ReadWriteSettings::default()
        })),
        ..Default::default()
    };
    let mut last_err = None;
    let mut ever_in_doubt: Option<Anomaly> = None;
    let mut held_attachment: Option<rtdb_host::handle::Attachment> = None;
    for attempt in 0..max_attempts {
        let active_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", active_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(err);
                    if attempt + 1 == max_attempts {
                        break;
                    }
                    effects.monotonic().sleep(backoff::delay(30, attempt)).await;
                    continue;
                }
            };
        if let Some(att) = newly_attached {
            held_attachment = Some(att);
        }
        session.state_mut().begin_with(settings.clone()).unwrap();
        let mut stage_err = None;
        for sql in statements {
            if let Err(err) = session
                .state_mut()
                .execute_operation(TxOp::sql((*sql).to_owned(), None))
                .await
            {
                stage_err = Some(err);
                break;
            }
        }
        if let Some(err) = stage_err {
            let _ = session.state_mut().rollback_tx();
            let needs_reattach = matches!(
                err.kind,
                Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable)
            ) || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED;
            last_err = Some(err);
            if attempt + 1 == max_attempts {
                break;
            }
            effects.monotonic().sleep(backoff::delay(25, attempt)).await;
            if needs_reattach && let Ok(att) = Box::pin(handle.attach("simdb")).await {
                held_attachment = Some(att);
            }
            continue;
        }
        match session.state_mut().commit_tx(None).await {
            Ok(rtdb_session::session::CommitResult::Executed(result)) => {
                if let Some(err) = result.error() {
                    if matches!(
                        err.kind,
                        Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable)
                    ) && let Ok(att) = Box::pin(handle.attach("simdb")).await
                    {
                        held_attachment = Some(att);
                    }
                    if err.effect() == OutcomeEffect::MayHaveApplied {
                        ever_in_doubt = Some(err.clone());
                    }
                    last_err = Some(err.clone());
                } else {
                    let tx_key = result.tx_key();
                    let version = u64::try_from(tx_key.tx_id.0).unwrap();
                    return (Ok((version, tx_key.system_time)), attempt + 1);
                }
            }
            Ok(other) => panic!("expected synchronous executed commit, got {other:?}"),
            Err(err) if is_spent_key(&err) => return (Err(err), attempt + 1),
            Err(err) => {
                if (matches!(
                    err.kind,
                    Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable)
                ) || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED)
                    && let Ok(att) = Box::pin(handle.attach("simdb")).await
                {
                    held_attachment = Some(att);
                }
                if err.effect() == OutcomeEffect::MayHaveApplied {
                    ever_in_doubt = Some(err.clone());
                }
                last_err = Some(err);
            }
        }
        if attempt + 1 < max_attempts {
            effects.monotonic().sleep(backoff::delay(30, attempt)).await;
        }
    }
    (
        Err(ever_in_doubt.or(last_err).expect("write failed without error")),
        max_attempts,
    )
}

async fn linearizable_read_docs(
    handle: &HostHandle,
    catalog: &str,
    reader: &str,
    min_known_version: u64,
    min_known_time: Timestamp,
    effects: &rtdb_effects::Effects,
) -> ObservedRead {
    let mut last_err: Option<String> = None;
    let mut held_attachment: Option<rtdb_host::handle::Attachment> = None;
    const ATTEMPTS: u64 = 40;
    for attempt in 0..ATTEMPTS {
        let current_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", current_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(format!("open_session: {err:?}"));
                    if attempt + 1 == ATTEMPTS {
                        break;
                    }
                    effects.monotonic().sleep(backoff::delay(30, attempt)).await;
                    continue;
                }
            };
        if let Some(att) = newly_attached {
            held_attachment = Some(att);
        }
        let active_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        match session
            .query_sql("SELECT _id, val FROM docs ORDER BY _id", vec![])
            .await
        {
            Ok(mut cursor) => {
                let cut = cursor
                    .context()
                    .catalog
                    .database(active_catalog)
                    .unwrap()
                    .partitions()[0]
                    .cut();
                let mut rows = BTreeMap::new();
                let mut read_ok = true;
                while let Some(batch) = match cursor.next_batch().await {
                    Ok(batch) => batch,
                    Err(err) => {
                        last_err = Some(format!("next_batch: {err:?}"));
                        read_ok = false;
                        None
                    }
                } {
                    let rb = batch.as_record_batch();
                    for row in 0..rb.num_rows() {
                        let Value::I64(id) =
                            read_value(rb.schema().field(0), rb.column(0).as_ref(), row).unwrap()
                        else {
                            panic!("expected i64 _id");
                        };
                        let Value::Utf8(val) =
                            read_value(rb.schema().field(1), rb.column(1).as_ref(), row).unwrap()
                        else {
                            panic!("expected utf8 val");
                        };
                        rows.insert(id, val);
                    }
                }
                if read_ok {
                    return ObservedRead {
                        reader: reader.to_owned(),
                        min_known_version,
                        min_known_time,
                        cut_version: cut.basis.position(),
                        cut_system_time: cut.recorded_time.unwrap_or(Timestamp::MIN),
                        rows,
                    };
                }
            }
            Err(err) => {
                last_err = Some(format!("query_sql: {err:?}"));
            }
        }
        if attempt + 1 < ATTEMPTS {
            effects.monotonic().sleep(backoff::delay(30, attempt)).await;
        }
    }
    panic!("linearizable read '{reader}' failed after retries: {last_err:?}");
}

async fn attach_with_retry(
    handle: &HostHandle,
    name: &str,
    phase: &str,
    effects: &rtdb_effects::Effects,
) -> rtdb_host::handle::Attachment {
    for attempt in 0..96 {
        match handle.attach(name).await {
            Ok(attachment) => return attachment,
            Err(err) if matches!(err.kind, Kind::Fault(_)) => {
                panic!("attach({name}) in {phase} hit internal fault on attempt {attempt}: {err:?}");
            }
            Err(err) => {
                let wait = err
                    .retry_after()
                    .map(|d| d.min(Duration::from_millis(1_200)))
                    .unwrap_or_else(|| backoff::delay(200, attempt));
                effects.monotonic().sleep(wait).await;
            }
        }
    }
    handle
        .attach(name)
        .await
        .unwrap_or_else(|err| panic!("attach({name}) in {phase} failed after retries: {err:?}"))
}

async fn assemble_with_retry<F, Fut>(
    make_spec: impl Fn() -> ProcessSpec,
    make_providers: F,
    effects: &rtdb_effects::Effects,
    label: &str,
) -> (HostHandle, rtdb_host::driver::HostDriver)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = rtdb_value::error::Result<rtdb_host::providers::Providers>>,
{
    let mut last_err = None;
    for attempt in 1..=20u64 {
        match assemble(make_spec(), make_providers().await.unwrap()).await {
            Ok(assembled) => return assembled,
            Err(error)
                if attempt < 20 && error.is(&Kind::Unavailable(UnavailableKind::Unavailable)) =>
            {
                last_err = Some(error);
                effects
                    .monotonic()
                    .sleep(backoff::delay(500, attempt - 1))
                    .await;
            }
            Err(error) => panic!("assemble({label}) failed on attempt {attempt}: {error:?}"),
        }
    }
    panic!("assemble({label}) exhausted retries: {last_err:?}");
}

fn fault_plan_for_mutation(mutation: FaultMutation, rng: &mut SplitMix64) -> FaultPlan {
    let refused = Anomaly::from_code(
        Code::new(
            "rtdb.sim-tree/injected-unavailable",
            Kind::Unavailable(UnavailableKind::Unavailable),
        ),
        "surgical multiverse fault",
    );
    let target_keeper = format!("keeper/{}", rng.range_u64(1, 6));
    match mutation {
        FaultMutation::CrashBeforeFsync => FaultPlan::empty().with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                .with_delay(80_000, Duration::from_millis(2), Duration::from_millis(10)),
        ),
        FaultMutation::DropCommitAck => FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                    .with_lose_ack(120_000)
                    .with_refuse(30_000, refused.clone())
                    .with_delay(40_000, Duration::from_millis(1), Duration::from_millis(6)),
            )
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("blob").with_operation("create"))
                    .with_lose_ack(80_000),
            )
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("registers").with_operation("put"))
                    .with_lose_ack(60_000),
            ),
        FaultMutation::DelayQuorumPastLease => FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                    .with_gray_delay(90_000, Duration::from_millis(55), Duration::from_millis(180))
                    .with_delay(60_000, Duration::from_millis(5), Duration::from_millis(20)),
            )
            .with_stream_policy(
                StreamPolicy::new(SiteFilter::for_domain("network"))
                    .with_delay(50_000, Duration::from_millis(2), Duration::from_millis(10)),
            ),
        FaultMutation::PartitionDuringRepair => FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("blob").with_operation("create"))
                    .with_refuse(40_000, refused.clone())
                    .with_delay(30_000, Duration::from_millis(2), Duration::from_millis(10)),
            )
            .with_stream_policy(
                StreamPolicy::new(SiteFilter::for_domain("network"))
                    .with_sever(12_000)
                    .with_fragment(25_000, 1, 32),
            ),
        FaultMutation::BitflipUnflushedTail => FaultPlan::empty().with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("read"))
                .with_delay(30_000, Duration::from_millis(1), Duration::from_millis(6)),
        ),
        FaultMutation::FlipBuggifySite => FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                    .with_refuse(30_000, refused.clone())
                    .with_lose_ack(30_000),
            )
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("registers").with_operation("put"))
                    .with_refuse(20_000, refused),
            ),
        FaultMutation::RandomDiverge => FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                    .with_refuse(25_000, refused.clone())
                    .with_lose_ack(25_000)
                    .with_delay(40_000, Duration::from_millis(1), Duration::from_millis(8)),
            )
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("blob").with_operation("create"))
                    .with_refuse(15_000, refused)
                    .with_lose_ack(15_000),
            ),
    }
}

/// Live distributed cluster snapshot that supports O(1)/CoW mid-run multiverse branching with zero
/// replay from step 0.
struct DistributedUniverse {
    root_seed: u64,
    cell: CellMedia,
    oracle: LinearizabilityOracle,
    typed_shadow: MemoryDatabase,
    next_key: i64,
    next_ephemeral_key: i64,
    erased_ephemeral_keys: BTreeSet<i64>,
    shadow_seq: u64,
    step_count: u32,
    active_features: u32,
    failover_count: u32,
    keeper_crashes: u32,
    lose_ack_settled: u32,
    skew_fences: u32,
    erasure_cycles: u32,
    corrupt_checks: u32,
    pending_wal_peak: i64,
    max_skew_micros: i64,
    max_retries: i64,
}

impl DistributedUniverse {
    /// Bootstraps a 6-keeper distributed `rtdb-host` cluster, initializes `docs`, `ephemeral_docs`,
    /// `acct`, and boot rows, then kills the initial writer abruptly so a live pending WAL tail and
    /// active keeper/object/register state remain ready for mid-run CoW branching.
    fn bootstrap(root_seed: u64) -> Self {
        let cell = CellMedia::with_epoch_and_clock_bounds(
            Seed(root_seed),
            DEFAULT_EPOCH,
            logkeeper_contract::ClockBounds::DEFAULT,
            FaultPlan::empty(),
        )
        .unwrap();
        let effects = cell.effects();
        let consultation = cell.consultation();
        consultation.set_dynamic_enabled(false);
        let cache_n0 = tempfile::tempdir().unwrap();

        let mut oracle = LinearizabilityOracle::default();
        let mut typed_shadow = create_typed_shadow(root_seed);
        let mut shadow_seq = 2u64;

        cell.block_on(async {
            let (control, control_driver) = assemble(
                sim_control_spec(root_seed, true),
                cell.control_providers(ProcessIdentity::new("control-root"))
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            let control_task = tokio::spawn(control_driver.run());
            effects.monotonic().sleep(Duration::from_secs(2)).await;

            let (node0, node0_driver) = assemble_with_retry(
                || sim_node_spec(&cell, cache_n0.path().to_owned(), "zone-a"),
                || cell.providers(ProcessIdentity::new("node-root"), "pool-a"),
                &effects,
                "node-root",
            )
            .await;
            let node0_task = tokio::spawn(node0_driver.run());

            node0.lifecycle().serving().await.unwrap();
            control.lifecycle().serving().await.unwrap();

            let att0 = attach_with_retry(&node0, "simdb", "bootstrap-root", &effects).await;
            let cat0 = att0.catalog().to_owned();

            let (idx_res, _) = execute_keyed_ops(
                &node0,
                &cat0,
                &write_key(&format!("root-{root_seed}-idx"), &effects),
                &["CREATE INDEX docs_val ON docs (val, _id)"],
                &effects,
                16,
            )
            .await;
            idx_res.unwrap();

            let (acct_res, _) = execute_keyed_ops(
                &node0,
                &cat0,
                &write_key(&format!("root-{root_seed}-acct"), &effects),
                &["INSERT INTO acct (_id, bal) VALUES (1, 100), (2, 100), (3, 100)"],
                &effects,
                16,
            )
            .await;
            acct_res.unwrap();

            let (eph_res, _) = execute_keyed_ops(
                &node0,
                &cat0,
                &write_key(&format!("root-{root_seed}-eph"), &effects),
                &["INSERT INTO ephemeral_docs (_id, val) VALUES (1, 'eph-seed-1'), (2, 'eph-seed-2')"],
                &effects,
                16,
            )
            .await;
            eph_res.unwrap();

            let boot_val = format!("boot-{root_seed}");
            let (boot_res, _) = execute_keyed_ops(
                &node0,
                &cat0,
                &write_key(&format!("root-{root_seed}-boot"), &effects),
                &[&format!("INSERT INTO docs (_id, val) VALUES (0, '{boot_val}')")],
                &effects,
                16,
            )
            .await;
            let (v0, t0) = boot_res.unwrap();
            oracle.record_write(CommittedWrite {
                key: 0,
                value: boot_val.clone(),
                version: v0,
                system_time: t0,
            });
            shadow_put(&mut typed_shadow, shadow_seq, 0, &boot_val, "unit/root", t0.0);
            shadow_seq += 1;

            // Abruptly kill the initial writer (leaving live keeper WAL tail & unparked head) and
            // quiesce control so no background tasks remain before CoW snapshotting.
            drop(att0);
            let mut life0 = node0.lifecycle();
            node0.kill();
            assert_eq!(life0.stopped().await, HostExit::Killed);
            node0_task.await.unwrap().unwrap();
            control.shutdown();
            control_task.await.unwrap().unwrap();
        });

        Self {
            root_seed,
            cell,
            oracle,
            typed_shadow,
            next_key: 1,
            next_ephemeral_key: 3,
            erased_ephemeral_keys: BTreeSet::new(),
            shadow_seq,
            step_count: 0,
            active_features: 0,
            failover_count: 0,
            keeper_crashes: 0,
            lose_ack_settled: 0,
            skew_fences: 0,
            erasure_cycles: 0,
            corrupt_checks: 0,
            pending_wal_peak: 1,
            max_skew_micros: 0,
            max_retries: 1,
        }
    }

    /// True mid-run CoW snapshot of the distributed cluster (`CellMedia::fork_snapshot` +
    /// `MemoryDatabase::fork_snapshot` + `LinearizabilityOracle::clone`) with zero replay from 0.
    fn fork_snapshot(&self, branch_seed: u64, faults: Option<FaultPlan>) -> (Self, Duration) {
        let start = WallInstant::now();
        let cell = self
            .cell
            .fork_snapshot(Seed(branch_seed), faults)
            .expect("CellMedia::fork_snapshot");
        let typed_shadow = self.typed_shadow.fork_snapshot();
        let oracle = self.oracle.clone();
        let dur = start.elapsed();
        (
            Self {
                root_seed: self.root_seed,
                cell,
                oracle,
                typed_shadow,
                next_key: self.next_key,
                next_ephemeral_key: self.next_ephemeral_key,
                erased_ephemeral_keys: self.erased_ephemeral_keys.clone(),
                shadow_seq: self.shadow_seq,
                step_count: self.step_count,
                active_features: self.active_features,
                failover_count: self.failover_count,
                keeper_crashes: self.keeper_crashes,
                lose_ack_settled: self.lose_ack_settled,
                skew_fences: self.skew_fences,
                erasure_cycles: self.erasure_cycles,
                corrupt_checks: self.corrupt_checks,
                pending_wal_peak: self.pending_wal_peak,
                max_skew_micros: self.max_skew_micros,
                max_retries: self.max_retries,
            },
            dur,
        )
    }

    fn precursor_mask(&self) -> u32 {
        let mut mask = 0u32;
        if self.keeper_crashes > 0 || self.lose_ack_settled > 0 {
            mask |= DistFeature::CompoundCrashLoseAckAndFailoverSettlement.bit();
        }
        if self.skew_fences > 0 || self.failover_count > 0 {
            mask |= DistFeature::CompoundSkewFenceAndBitemporalMonotonicity.bit();
        }
        if self.failover_count >= 1 || self.erasure_cycles >= 1 {
            mask |= DistFeature::CompoundDeepMultiFailoverErasureAndConservation.bit();
        }
        if self.corrupt_checks > 0 || self.failover_count >= 1 {
            mask |= DistFeature::CompoundCorruptStorageFailClosedThenHeal.bit();
        }
        if self.step_count >= 2 && (self.active_features.count_ones() >= 2) {
            mask |= DistFeature::CompoundTripleDepthFaultCascadeConvergence.bit();
        }
        mask
    }

    fn stage_progress(&self) -> u32 {
        self.failover_count.min(4) * 2
            + self.keeper_crashes.min(3) * 2
            + self.lose_ack_settled.min(3) * 2
            + self.skew_fences.min(3) * 2
            + self.erasure_cycles.min(3) * 2
            + self.corrupt_checks.min(2) * 2
    }

    /// Canonical 64-bit semantic state hash over abstract distributed cluster topology and fault
    /// state — completely independent of pointer addresses, raw row values, or wall timestamps.
    fn semantic_state_hash(&self) -> u64 {
        let mut h = SemanticHasher::new();
        let (latest_ver, _) = self.oracle.latest_committed();
        let disk_stats = self.cell.keepers().disk_stats();
        h.write_u64(log2_bucket(latest_ver));
        h.write_u64(log2_bucket(self.next_key.max(0) as u64));
        h.write_u64(u64::from(self.active_features));
        h.write_u64(u64::from(self.precursor_mask()));
        h.write_u64(
            log2_bucket(u64::from(self.failover_count))
                | (log2_bucket(u64::from(self.keeper_crashes)) << 6)
                | (log2_bucket(u64::from(self.lose_ack_settled)) << 12)
                | (log2_bucket(u64::from(self.skew_fences)) << 18)
                | (log2_bucket(u64::from(self.erasure_cycles)) << 24)
                | (log2_bucket(u64::from(self.corrupt_checks)) << 30),
        );
        h.write_u64(
            log2_bucket(self.erased_ephemeral_keys.len() as u64)
                | (log2_bucket(self.oracle.in_doubt_values.len() as u64) << 8)
                | (log2_bucket(self.pending_wal_peak.max(0) as u64) << 16)
                | (log2_bucket(self.max_skew_micros.max(0) as u64) << 24)
                | (log2_bucket(self.max_retries.max(0) as u64) << 32)
                | (log2_bucket(self.typed_shadow.cut().basis.position()) << 40),
        );
        h.write_u64(
            log2_bucket(disk_stats.crashes)
                | (log2_bucket(disk_stats.torn_wal_submissions) << 8)
                | (log2_bucket(disk_stats.pending_dir_ops_dropped) << 16)
                | (log2_bucket(disk_stats.write_faults + disk_stats.sync_faults) << 24),
        );
        h.finish()
    }

    fn state_hash(&self) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        h = fnv_mix(h, self.step_count as u64);
        h = fnv_mix(h, self.active_features as u64);
        h = fnv_mix(h, self.oracle.writes.len() as u64);
        h = fnv_mix(h, self.oracle.reads.len() as u64);
        h = fnv_mix(h, self.erased_ephemeral_keys.len() as u64);
        h = fnv_mix(h, self.typed_shadow.cut().basis.position());
        let (ver, ts) = self.oracle.latest_committed();
        h = fnv_mix(h, ver);
        h = fnv_mix(h, ts.0 as u64);
        h
    }

    fn location_id(&self, mutation: FaultMutation, step_features: u32) -> u32 {
        let mut h = 0x811c_9dc5u32;
        let mix = |acc: &mut u32, v: u32| {
            *acc ^= v;
            *acc = acc.wrapping_mul(0x0100_0193);
        };
        mix(&mut h, mutation.tag());
        mix(&mut h, step_features);
        mix(&mut h, self.failover_count.min(15));
        mix(&mut h, self.keeper_crashes.min(15));
        mix(&mut h, self.lose_ack_settled.min(15));
        mix(&mut h, self.skew_fences.min(15));
        mix(&mut h, self.erasure_cycles.min(15));
        mix(&mut h, self.corrupt_checks.min(15));
        h
    }

    /// Executes one surgical distributed fault burst directly from the mid-run snapshot, then
    /// verifies linearizability, durability, bitemporal monotonicity, transfer conservation, and
    /// erasure/fencing bounds before leaving the cluster quiescent for deeper CoW branching.
    fn run_surgical_burst(
        &mut self,
        branch_seed: u64,
        tree_depth: u32,
        mutation: FaultMutation,
        branch_edges: &mut EdgeBitmap,
    ) -> (u32, BuggifyReport, SimDiskStats) {
        let mut rng = SplitMix64::new(branch_seed);
        let effects = self.cell.effects();
        let consultation = self.cell.consultation();
        consultation.set_dynamic_enabled(false);
        let cache_a = tempfile::tempdir().unwrap();
        let cache_b = tempfile::tempdir().unwrap();
        let cache_probe = tempfile::tempdir().unwrap();
        let label = format!(
            "sim_tree(root={},depth={},mut={},seed={branch_seed:#x})",
            self.root_seed, tree_depth, mutation
        );

        let buggify_cfg = match mutation {
            FaultMutation::FlipBuggifySite => BuggifyConfig {
                activation_ppm: 650_000,
                default_fire_ppm: 120_000,
                fire_scale_ppm: 1_800_000,
            },
            _ => BuggifyConfig::swarm_for_seed(branch_seed),
        };
        let step_idx = self.step_count;
        let prev_loc = self.location_id(mutation, 0);

        if sancov_is_compiled() {
            sancov_reset();
        }

        let (step_features, buggify_report) = self.cell.block_on(async {
            let buggify_guard = BuggifyGuard::enter(branch_seed, buggify_cfg);
            rtdb_effects::buggify::set_enabled(false);
            let mut features = 0u32;
            let members = self.cell.keepers().members();
            assert_eq!(members.len(), 6);

            // Boot fresh control + 2 pool nodes over the mid-run forked media (no genesis needed).
            let (control, control_driver) = assemble(
                sim_control_spec(self.root_seed, false),
                self.cell
                    .control_providers(ProcessIdentity::new(format!("ctrl-d{tree_depth}-s{step_idx}")))
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            let control_task = tokio::spawn(control_driver.run());

            let node_a_name = format!("node-a-d{tree_depth}-s{step_idx}");
            let node_b_name = format!("node-b-d{tree_depth}-s{step_idx}");
            let (node_a, node_a_driver) = assemble_with_retry(
                || sim_node_spec(&self.cell, cache_a.path().to_owned(), "zone-a"),
                || self.cell.providers(ProcessIdentity::new(node_a_name.clone()), "pool-a"),
                &effects,
                &node_a_name,
            )
            .await;
            let node_a_task = tokio::spawn(node_a_driver.run());

            let (node_b, node_b_driver) = assemble_with_retry(
                || sim_node_spec(&self.cell, cache_b.path().to_owned(), "zone-b"),
                || self.cell.providers(ProcessIdentity::new(node_b_name.clone()), "pool-a"),
                &effects,
                &node_b_name,
            )
            .await;
            let node_b_task = tokio::spawn(node_b_driver.run());

            // Advance past prior killed writer's member_ttl (6s) + 2q (2s) + quiet_ms (1s).
            effects.monotonic().sleep(Duration::from_secs(10)).await;
            node_a.lifecycle().serving().await.unwrap();
            node_b.lifecycle().serving().await.unwrap();
            control.lifecycle().serving().await.unwrap();

            // Surgical pre-attach faults depending on mutation:
            let zone_idx = (rng.next_u64() % 3) as usize;
            let primary_keeper = members[zone_idx].keeper;
            let peer_keeper = members[(zone_idx + 1) % members.len()].keeper;
            let part_keeper = members[(zone_idx + 2) % members.len()].keeper;
            let mut wall_ahead_active: Option<logkeeper_contract::KeeperId> = None;

            match mutation {
                FaultMutation::CrashBeforeFsync => {
                    let skew = Skew {
                        offset_micros: rng.range_i64(-250, 250),
                        rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
                    };
                    let dropped = self
                        .cell
                        .keepers()
                        .crash_unfsynced(primary_keeper, skew)
                        .unwrap();
                    self.pending_wal_peak = self.pending_wal_peak.max((dropped as i64) + 1);
                    self.keeper_crashes += 1;
                    features |= DistFeature::UnfsyncedKeeperCrashAndStaleEpochFence.bit();
                }
                FaultMutation::DelayQuorumPastLease => {
                    let skew_us = rng.range_i64(250_000_000, 290_000_000);
                    let ahead = Skew {
                        offset_micros: skew_us,
                        rate_ppm: NonZeroU32::new(1_000_250).unwrap(),
                    };
                    assert!(self.cell.keepers().stop(primary_keeper));
                    self.cell
                        .keepers()
                        .start(primary_keeper, KeeperMedia::Fresh, ahead)
                        .unwrap();
                    wall_ahead_active = Some(primary_keeper);
                    self.max_skew_micros = self.max_skew_micros.max(skew_us);
                    self.skew_fences += 1;
                    features |= DistFeature::UnfsyncedKeeperCrashAndStaleEpochFence.bit();
                }
                FaultMutation::BitflipUnflushedTail => {
                    // Prove real SimDisk negative controls reject corrupt closed WAL & slots!
                    let report = self
                        .cell
                        .keepers()
                        .verify_corrupt_controls(peer_keeper)
                        .unwrap_or_else(|err| {
                            panic!("{label}: corrupt control verification failed: {err:?}")
                        });
                    assert!(
                        report.closed_wal > 0 && report.slot_total() > 0,
                        "{label}: expected positive corrupt-control rejections, got {report:?}"
                    );
                    self.corrupt_checks += 1;
                    features |= DistFeature::SimdiskBitflipAndCorruptTailRejection.bit();

                    // Scope harsh SimDisk faults to one replica (X-10 f=1).
                    self.cell.keepers().set_replica_disk_faults(
                        primary_keeper,
                        SimDiskFaults {
                            enabled: true,
                            fail_before_write_ppm: 2,
                            fail_partial_write_ppm: 2,
                            fail_before_sync_ppm: 2,
                            fail_on_read_ppm: 1,
                            misdirected_io_ppm: 0,
                            crash_tear_tail_ppm: 650,
                            crash_reorder_ppm: 500,
                            read_max_delay_us: 300,
                            write_max_delay_us: 600,
                            sync_max_delay_us: 1_500,
                            gray_slow_ppm: 25,
                            slow_delay_us: 12_000,
                        },
                    );
                }
                _ => {}
            }

            // Attach node_a (fails over from the killed parent writer's live WAL tail!).
            let att_a = attach_with_retry(&node_a, "simdb", &label, &effects).await;
            let cat_a = att_a.catalog().to_owned();
            self.failover_count += 1;
            features |= DistFeature::FailoverDuringPendingWalTail.bit();

            // Enable dynamic faults & BUGGIFY for the live workload burst.
            consultation.set_dynamic_enabled(true);
            rtdb_effects::buggify::set_enabled(true);

            let part_filter = SiteFilter::for_domain("keeper")
                .with_process(ProcessIdentity::new(node_a_name.clone()))
                .with_detail(format!("keeper/{}", part_keeper.0));
            if mutation == FaultMutation::PartitionDuringRepair {
                consultation.partition_call(
                    part_filter.clone(),
                    CallFault::Refuse(Anomaly::from_code(
                        Code::new(
                            "rtdb.sim-tree/keeper-partition",
                            Kind::Unavailable(UnavailableKind::Unavailable),
                        ),
                        "transient keeper partition during repair",
                    )),
                );
            }

            let mut unsettled: Vec<(i64, String, ClientKey, String)> = Vec::new();
            let mut local_max_retries = 1u64;

            // Execute 2 keyed writes + 1 atomic account transfer under active surgical faults.
            for w_idx in 0..2usize {
                let key = if w_idx == 1 && self.next_key > 1 && rng.next_u64() % 2 == 0 {
                    // Overwrite an existing key to stress bitemporal [from, to) tiling!
                    (rng.next_u64() % (self.next_key as u64)) as i64
                } else {
                    let k = self.next_key;
                    self.next_key += 1;
                    k
                };
                let val = format!("d{tree_depth}-s{step_idx}-w{w_idx}-{branch_seed:x}");
                let ckey = write_key(
                    &format!("st-{branch_seed:x}-d{tree_depth}-s{step_idx}-w{w_idx}"),
                    &effects,
                );
                let sql = if key < self.next_key - 1 && self.oracle.writes.iter().any(|w| w.key == key) {
                    format!("UPDATE docs SET val = '{val}' WHERE _id = {key}")
                } else {
                    format!("INSERT INTO docs (_id, val) VALUES ({key}, '{val}')")
                };
                let (res, attempts) =
                    execute_keyed_ops(&node_a, &cat_a, &ckey, &[&sql], &effects, 8).await;
                local_max_retries = local_max_retries.max(attempts);
                match res {
                    Ok((ver, ts)) => {
                        self.oracle.record_write(CommittedWrite {
                            key,
                            value: val.clone(),
                            version: ver,
                            system_time: ts,
                        });
                        let unit_name = format!("unit/key-{key}");
                        shadow_put(&mut self.typed_shadow, self.shadow_seq, key, &val, &unit_name, ts.0);
                        self.shadow_seq += 1;
                    }
                    Err(err) => {
                        if err.effect() == OutcomeEffect::MayHaveApplied {
                            self.oracle.record_in_doubt(key, val.clone());
                            unsettled.push((key, val, ckey, sql));
                        }
                    }
                }
            }

            // Atomic transfer on `acct` conserving SUM(bal) == 300.
            let from = ((branch_seed as i64).abs() % 3) + 1;
            let to = (from % 3) + 1;
            let xfer_key = write_key(&format!("xfer-{branch_seed:x}-{step_idx}"), &effects);
            let debit = format!("UPDATE acct SET bal = bal - 5 WHERE _id = {from}");
            let credit = format!("UPDATE acct SET bal = bal + 5 WHERE _id = {to}");
            let (_, xfer_attempts) =
                execute_keyed_ops(&node_a, &cat_a, &xfer_key, &[&debit, &credit], &effects, 8)
                    .await;
            local_max_retries = local_max_retries.max(xfer_attempts);

            // Logical erasure + partition heal on PartitionDuringRepair / RandomDiverge.
            if matches!(
                mutation,
                FaultMutation::PartitionDuringRepair | FaultMutation::RandomDiverge
            ) {
                let eph_id = self.next_ephemeral_key;
                self.next_ephemeral_key += 1;
                let ins_eph = format!(
                    "INSERT INTO ephemeral_docs (_id, val) VALUES ({eph_id}, 'eph-{branch_seed:x}')"
                );
                let _ = execute_keyed_ops(
                    &node_a,
                    &cat_a,
                    &write_key(&format!("eph-ins-{branch_seed:x}-{eph_id}"), &effects),
                    &[&ins_eph],
                    &effects,
                    8,
                )
                .await;

                // Heal partition mid-repair before erasing so erasure converges cleanly.
                if mutation == FaultMutation::PartitionDuringRepair {
                    effects.monotonic().sleep(Duration::from_millis(80)).await;
                    consultation.heal_call(&part_filter);
                }

                let erase_sql = format!("ERASE FROM ephemeral_docs WHERE _id = {eph_id}");
                // An erase whose answer was lost redacts the receipt its own retry would compare, so that key is spent.
                // Erasing the same row again under a new key is what settles it.
                let mut send = 0;
                let erase_res = loop {
                    let key = write_key(&format!("eph-erase-{branch_seed:x}-{eph_id}-{send}"), &effects);
                    let (erased, _) =
                        execute_keyed_ops(&node_a, &cat_a, &key, &[&erase_sql], &effects, 12).await;
                    send += 1;
                    if send == 4 || !matches!(&erased, Err(err) if is_spent_key(err)) {
                        break erased;
                    }
                };
                if let Ok((_, erase_ts)) = erase_res {
                    self.erased_ephemeral_keys.insert(eph_id);
                    self.erasure_cycles += 1;
                    let unit_name = format!("unit/eph-{eph_id}");
                    shadow_put(
                        &mut self.typed_shadow,
                        self.shadow_seq,
                        10_000 + eph_id,
                        "eph",
                        &unit_name,
                        erase_ts.0,
                    );
                    self.shadow_seq += 1;
                    shadow_erase(
                        &mut self.typed_shadow,
                        self.shadow_seq,
                        &unit_name,
                        erase_ts.0 + 1,
                    );
                    self.shadow_seq += 1;
                    features |=
                        DistFeature::PartitionHealWithConcurrentCompactionAndErasure.bit();
                }
            }

            // Mid-burst linearizable read on node_a.
            let (cur_v, cur_t) = self.oracle.latest_committed();
            let mid_read =
                linearizable_read_docs(&node_a, &cat_a, "mid-node-a", cur_v, cur_t, &effects).await;
            self.oracle.record_read(mid_read);

            // On BitflipUnflushedTail, verify corrupt sealed storage bytes fail closed on a cold probe node!
            if mutation == FaultMutation::BitflipUnflushedTail {
                consultation.set_dynamic_enabled(false);
                let probe_name = format!("probe-corrupt-d{tree_depth}-s{step_idx}");
                let (probe, probe_driver) = assemble_with_retry(
                    || sim_node_spec(&self.cell, cache_probe.path().to_owned(), "zone-c"),
                    || self.cell.providers(ProcessIdentity::new(probe_name.clone()), "pool-a"),
                    &effects,
                    &probe_name,
                )
                .await;
                let probe_task = tokio::spawn(probe_driver.run());
                probe.lifecycle().serving().await.unwrap();

                let c_read = SiteFilter::for_domain("blob")
                    .with_process(ProcessIdentity::new(probe_name.clone()))
                    .with_operation("read");
                let c_tagged = SiteFilter::for_domain("blob")
                    .with_process(ProcessIdentity::new(probe_name.clone()))
                    .with_operation("get_tagged");
                consultation.partition_call(c_read, CallFault::CorruptBytes);
                consultation.partition_call(c_tagged, CallFault::CorruptBytes);
                let probe_res = probe.attach("simdb").await;
                assert!(
                    probe_res.is_err(),
                    "{label}: cold attach over corrupted storage objects MUST fail closed!"
                );
                consultation.heal_all();
                probe.shutdown();
                probe_task.await.unwrap().unwrap();
                features |= DistFeature::CompoundCorruptStorageFailClosedThenHeal.bit();
            }

            // Kill node_a abruptly mid-run -> second failover to node_b!
            drop(att_a);
            let mut life_a = node_a.lifecycle();
            node_a.kill();
            assert_eq!(life_a.stopped().await, HostExit::Killed);
            node_a_task.await.unwrap().unwrap();

            // On CrashBeforeFsync, crash a keeper in the faulted zone right after killing node_a!
            if mutation == FaultMutation::CrashBeforeFsync {
                let dropped = self
                    .cell
                    .keepers()
                    .crash_unfsynced(primary_keeper, Skew::NONE)
                    .unwrap();
                self.pending_wal_peak = self.pending_wal_peak.max((dropped as i64) + 1);
                self.keeper_crashes += 1;
            }

            // Heal transient faults and restore wall-ahead keeper before node_b takeover & strict audit.
            consultation.heal_all();
            consultation.set_dynamic_enabled(false);
            self.cell.keepers().set_disk_faults_enabled(false);
            if let Some(wa_keeper) = wall_ahead_active {
                assert!(self.cell.keepers().stop(wa_keeper));
                self.cell
                    .keepers()
                    .start(wa_keeper, KeeperMedia::Fresh, Skew::NONE)
                    .unwrap();
            }
            effects.monotonic().sleep(Duration::from_secs(10)).await;

            let att_b = attach_with_retry(&node_b, "simdb", &format!("{label}-node-b"), &effects).await;
            let cat_b = att_b.catalog().to_owned();
            self.failover_count += 1;

            // Settle any in-doubt keyed writes on node_b using exact ClientKey idempotency!
            if !unsettled.is_empty() {
                for (key, val, ckey, sql) in unsettled {
                    let (settled, attempts) =
                        execute_keyed_ops(&node_b, &cat_b, &ckey, &[&sql], &effects, 16).await;
                    local_max_retries = local_max_retries.max(attempts);
                    let (ver, ts) = settled.unwrap_or_else(|err| {
                        panic!("{label}: failed to settle in-doubt keyed write for key={key}: {err:?}")
                    });
                    self.oracle.record_write(CommittedWrite {
                        key,
                        value: val.clone(),
                        version: ver,
                        system_time: ts,
                    });
                    shadow_put(
                        &mut self.typed_shadow,
                        self.shadow_seq,
                        key,
                        &val,
                        &format!("unit/key-{key}"),
                        ts.0,
                    );
                    self.shadow_seq += 1;
                    self.lose_ack_settled += 1;
                }
                features |= DistFeature::SplitQuorumWriteRetryLinearizability.bit();
            } else if mutation == FaultMutation::DropCommitAck {
                // Even if LoseAck retried cleanly inside execute_keyed_ops, check trace for LoseAck!
                if self
                    .cell
                    .trace()
                    .iter()
                    .any(|e| e.outcome == TraceOutcome::LoseAck)
                {
                    self.lose_ack_settled += 1;
                    features |= DistFeature::SplitQuorumWriteRetryLinearizability.bit();
                }
            }

            // Perform one post-failover write on node_b to prove live write progress after takeover.
            let post_key = self.next_key;
            self.next_key += 1;
            let post_val = format!("post-d{tree_depth}-s{step_idx}-{branch_seed:x}");
            let (post_res, post_attempts) = execute_keyed_ops(
                &node_b,
                &cat_b,
                &write_key(&format!("post-{branch_seed:x}-{step_idx}"), &effects),
                &[&format!(
                    "INSERT INTO docs (_id, val) VALUES ({post_key}, '{post_val}')"
                )],
                &effects,
                12,
            )
            .await;
            local_max_retries = local_max_retries.max(post_attempts);
            let (pv, pt) = post_res.unwrap();
            self.oracle.record_write(CommittedWrite {
                key: post_key,
                value: post_val.clone(),
                version: pv,
                system_time: pt,
            });
            shadow_put(
                &mut self.typed_shadow,
                self.shadow_seq,
                post_key,
                &post_val,
                &format!("unit/key-{post_key}"),
                pt.0,
            );
            self.shadow_seq += 1;

            self.max_retries = self.max_retries.max(local_max_retries as i64);

            // 1. Strict Linearizability verification (`RTDB.System.Sim.Linearized`)!
            let (max_v, max_t) = self.oracle.latest_committed();
            let final_read =
                linearizable_read_docs(&node_b, &cat_b, "quiescent-node-b", max_v, max_t, &effects)
                    .await;
            self.oracle.verify_strict(&label, &final_read);

            // 2. Bitemporal monotonicity + ordered index agreement + transfer conservation + erasure check!
            let (mut session, _att) = try_open_session(&node_b, "simdb", &cat_b, &effects)
                .await
                .unwrap();

            // Ordered index agrees with base rows.
            let mut idx_rows = Vec::new();
            let mut idx_cursor = session
                .query_sql(
                    "SELECT _id, val FROM docs WHERE val >= '' ORDER BY val, _id",
                    vec![],
                )
                .await
                .unwrap();
            while let Some(batch) = idx_cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for r in 0..rb.num_rows() {
                    let Value::I64(id) =
                        read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()
                    else {
                        panic!("expected i64");
                    };
                    let Value::Utf8(val) =
                        read_value(rb.schema().field(1), rb.column(1).as_ref(), r).unwrap()
                    else {
                        panic!("expected utf8");
                    };
                    idx_rows.push((val, id));
                }
            }
            let mut expected_idx: Vec<(String, i64)> = final_read
                .rows
                .iter()
                .map(|(&id, val)| (val.clone(), id))
                .collect();
            expected_idx.sort();
            assert_eq!(idx_rows, expected_idx, "{label}: ordered index mismatch");

            // Bitemporal `FOR SYSTEM_TIME ALL` versions tile and open versions == final_read!
            let mut hist_cursor = session
                .query_sql(
                    "SELECT _id, val, _system_from, _system_to FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF TIMESTAMP '2200-01-01T00:00:00Z'",
                    vec![],
                )
                .await
                .unwrap();
            let mut versions = Vec::new();
            while let Some(batch) = hist_cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for r in 0..rb.num_rows() {
                    let Value::I64(id) =
                        read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()
                    else {
                        panic!("expected i64");
                    };
                    let Value::Utf8(val) =
                        read_value(rb.schema().field(1), rb.column(1).as_ref(), r).unwrap()
                    else {
                        panic!("expected utf8");
                    };
                    let Value::Timestamp { value: from, .. } =
                        read_value(rb.schema().field(2), rb.column(2).as_ref(), r).unwrap()
                    else {
                        panic!("expected timestamp _system_from");
                    };
                    let to = match read_value(rb.schema().field(3), rb.column(3).as_ref(), r).unwrap() {
                        Value::Null => None,
                        Value::Timestamp { value, .. } => Some(value),
                        other => panic!("unexpected _system_to: {other:?}"),
                    };
                    versions.push(history_law::Version {
                        row: history_law::Row { id, val, n: 0 },
                        from,
                        to,
                    });
                }
            }
            let final_hist_rows: Vec<history_law::Row> = final_read
                .rows
                .iter()
                .map(|(&id, val)| history_law::Row {
                    id,
                    val: val.clone(),
                    n: 0,
                })
                .collect();
            history_law::versions_tile(&versions)
                .and_then(|()| history_law::current_is_open(&versions, &final_hist_rows))
                .unwrap_or_else(|v| panic!("{label}: bitemporal history violation: {v}"));

            // Transfer conservation (`SUM(bal) == 300`).
            let mut bal_cursor = session.query_sql("SELECT bal FROM acct", vec![]).await.unwrap();
            let mut total_bal = 0i64;
            while let Some(batch) = bal_cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for r in 0..rb.num_rows() {
                    let Value::I64(b) =
                        read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()
                    else {
                        panic!("expected i64 bal");
                    };
                    total_bal += b;
                }
            }
            assert_eq!(
                total_bal, 300,
                "{label}: transfer conservation violated (expected 300, got {total_bal})"
            );

            // Erased ephemeral rows MUST remain invisible across failover and FOR SYSTEM_TIME ALL!
            if !self.erased_ephemeral_keys.is_empty() {
                let mut eph_cursor = session
                    .query_sql(
                        "SELECT _id FROM ephemeral_docs FOR SYSTEM_TIME ALL",
                        vec![],
                    )
                    .await
                    .unwrap();
                while let Some(batch) = eph_cursor.next_batch().await.unwrap() {
                    let rb = batch.as_record_batch();
                    for r in 0..rb.num_rows() {
                        let Value::I64(id) =
                            read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap()
                        else {
                            panic!("expected i64 eph _id");
                        };
                        assert!(
                            !self.erased_ephemeral_keys.contains(&id),
                            "{label}: erased ephemeral key {id} resurrected in FOR SYSTEM_TIME ALL!"
                        );
                    }
                }
            }

            // Evaluate compound multi-depth distributed features!
            if self.keeper_crashes > 0 && self.lose_ack_settled > 0 && self.failover_count >= 2 {
                features |= DistFeature::CompoundCrashLoseAckAndFailoverSettlement.bit();
            }
            if self.skew_fences > 0 && versions.len() > final_read.rows.len() {
                features |= DistFeature::CompoundSkewFenceAndBitemporalMonotonicity.bit();
            }
            if self.failover_count >= 3 && self.erasure_cycles >= 1 {
                features |= DistFeature::CompoundDeepMultiFailoverErasureAndConservation.bit();
            }
            if tree_depth >= 3
                && (self.active_features | features).count_ones() >= 4
            {
                features |= DistFeature::CompoundTripleDepthFaultCascadeConvergence.bit();
            }

            // Kill node_b abruptly (preserving live keeper WAL state for deeper CoW forks!) and
            // shut down control cleanly so zero runtime tasks remain.
            drop(att_b);
            let mut life_b = node_b.lifecycle();
            node_b.kill();
            assert_eq!(life_b.stopped().await, HostExit::Killed);
            node_b_task.await.unwrap().unwrap();
            control.shutdown();
            control_task.await.unwrap().unwrap();

            let report = buggify_guard.finish();
            (features, report)
        });

        self.step_count += 1;
        self.active_features |= step_features;

        // Record semantic control-flow transitions (port trace outcomes + distributed state) into EdgeBitmap.
        let mut cur_loc = prev_loc;
        for entry in self.cell.trace() {
            let outcome_tag = match entry.outcome {
                TraceOutcome::Proceed => 1u32,
                TraceOutcome::Delay(_) => 2,
                TraceOutcome::Refuse(_) => 3,
                TraceOutcome::LoseAck => 4,
                TraceOutcome::CorruptBytes => 5,
                TraceOutcome::Sever => 6,
                TraceOutcome::Fragment(_) => 7,
            };
            let domain_tag = match entry.domain {
                "keeper" => 10,
                "blob" => 20,
                "registers" => 30,
                "network" => 40,
                "segment-keys" => 50,
                "key-service" => 60,
                _ => 70,
            };
            let next_loc = (domain_tag << 8)
                ^ (outcome_tag << 4)
                ^ (if entry.kind == TraceKind::Stream { 1 } else { 0 });
            branch_edges.record_transition(cur_loc, next_loc);
            cur_loc = next_loc;
        }
        let end_loc = self.location_id(mutation, step_features);
        branch_edges.record_transition(cur_loc, end_loc);
        if sancov_is_compiled() {
            sancov_snapshot_into(branch_edges, true);
        }

        let disk_stats = self.cell.keepers().disk_stats();
        (step_features, buggify_report, disk_stats)
    }
}

struct DistFrontierEntry {
    universe: DistributedUniverse,
    semantic_hash: u64,
    feature_mask: u32,
    precursor_mask: u32,
    progress: u32,
    tree_depth: u32,
    novelty_bonus: f64,
    lineage: BranchLineage,
    visits: u32,
}

fn dist_frontier_score_fields(
    feature_mask: u32,
    precursor_mask: u32,
    progress: u32,
    tree_depth: u32,
    novelty_bonus: f64,
    state_weight: f64,
    visits: u32,
    freq: &[u64; DIST_FEATURE_COUNT],
) -> f64 {
    let mut score = (progress as f64) * 0.25
        + novelty_bonus * 0.30
        + state_weight * 0.75
        + (tree_depth as f64) * 1.1;
    for (idx, &count) in freq.iter().enumerate() {
        let bit = 1u32 << idx;
        if (feature_mask & bit) != 0 {
            let weight = if idx >= DIST_RARE_START { 7.0 } else { 1.5 };
            score += weight / (count.max(1) as f64);
        }
        if (precursor_mask & bit) != 0 {
            score += 4.0 / ((count + 1) as f64);
        }
    }
    let dedup_factor = 0.25 + 0.75 * state_weight;
    (score * dedup_factor) / (1.0 + 1.25 * (visits as f64))
}

fn dist_frontier_score(
    entry: &DistFrontierEntry,
    freq: &[u64; DIST_FEATURE_COUNT],
    deduper: &StateDeduper,
) -> f64 {
    dist_frontier_score_fields(
        entry.feature_mask,
        entry.precursor_mask,
        entry.progress,
        entry.tree_depth,
        entry.novelty_bonus,
        deduper.weight_for(entry.semantic_hash),
        entry.visits,
        freq,
    )
}

fn record_dist_features(freq: &mut [u64; DIST_FEATURE_COUNT], mask: u32) -> bool {
    let mut hit_new = false;
    let mut bits = mask;
    while bits != 0 {
        let idx = bits.trailing_zeros() as usize;
        if freq[idx] == 0 {
            hit_new = true;
        }
        freq[idx] += 1;
        bits &= bits - 1;
    }
    hit_new
}

fn record_dist_extremities(
    tracker: &mut ExtremityTracker,
    u: &DistributedUniverse,
    tree_depth: u32,
    disk_stats: &SimDiskStats,
) -> f64 {
    let mut nov = 0.0;
    nov += tracker.record_max(METRIC_MAX_BRANCH_DEPTH, i64::from(tree_depth));
    nov += tracker.record_max(METRIC_MAX_PENDING_WAL_TAIL, u.pending_wal_peak);
    nov += tracker.record_max(METRIC_MAX_SKEW_MICROS, u.max_skew_micros);
    nov += tracker.record_max(METRIC_MAX_RETRIES, u.max_retries);
    nov += tracker.record_max(
        METRIC_MAX_UNCOLLECTED_TOMBSTONES,
        u.erased_ephemeral_keys.len() as i64,
    );
    nov += tracker.record_max(
        METRIC_MAX_SIMDISK_CRASHES,
        (disk_stats.crashes as i64) + i64::from(u.keeper_crashes),
    );
    nov
}

#[derive(Clone, Debug)]
struct DistRunStats {
    bursts: usize,
    cow_forks: usize,
    total_fork_dur: Duration,
    median_fork_us: f64,
    wall_dur: Duration,
    feature_freqs: [u64; DIST_FEATURE_COUNT],
    final_state_hash: u64,
    max_depth_reached: u32,
    depth_histogram: [usize; 6],
    covered_edges: usize,
    covered_buckets: usize,
    edge_digest: u64,
    unique_semantic_states: u64,
    suppressed_duplicate_states: u64,
    state_deduper_digest: u64,
    extremity_watermarks: BTreeMap<String, i64>,
    disk_stats: SimDiskStats,
    buggify_fires: u64,
    frontier_records: Vec<FrontierRecord>,
}

impl DistRunStats {
    fn unique_features(&self) -> usize {
        self.feature_freqs.iter().filter(|&&c| c > 0).count()
    }

    fn rare_compound_hits(&self) -> u64 {
        self.feature_freqs[DIST_RARE_START..].iter().sum()
    }

    fn mean_fork_us(&self) -> f64 {
        if self.cow_forks == 0 {
            0.0
        } else {
            (self.total_fork_dur.as_secs_f64() * 1e6) / (self.cow_forks as f64)
        }
    }
}

/// Linear baseline search: runs independent 2-burst trajectories from scratch with no mid-run CoW
/// snapshotting or priority-queue tree climbing.
fn run_distributed_linear_search(master_seed: u64, budget_bursts: usize) -> DistRunStats {
    let start = WallInstant::now();
    let mut freq = [0u64; DIST_FEATURE_COUNT];
    let mut global_edges = EdgeBitmap::new();
    let mut extremities = ExtremityTracker::new();
    let mut state_deduper = StateDeduper::new();
    let mut disk_totals = SimDiskStats::default();
    let buggify_sweep = BuggifySweepStats::new();
    let mut bursts_done = 0usize;
    let mut traj = 0u64;
    let mut state_hash = 0xcbf2_9ce4_8422_2325u64;

    while bursts_done < budget_bursts {
        let root_seed = fnv_mix(master_seed, traj + 1);
        let mut u = DistributedUniverse::bootstrap(root_seed);
        let _ = state_deduper.observe(u.semantic_state_hash());
        let run_len = 2.min(budget_bursts - bursts_done);
        for local in 0..run_len {
            let step_seed = fnv_mix(root_seed ^ 0x114e_a700, local as u64 + 1);
            let mut rng = SplitMix64::new(step_seed);
            let mutation = FaultMutation::from_index((traj as usize) + local);
            let plan = fault_plan_for_mutation(mutation, &mut rng);
            let (mut step_u, _) = u.fork_snapshot(step_seed, Some(plan));
            let mut branch_edges = EdgeBitmap::new();
            let (sf, report, ds) =
                step_u.run_surgical_burst(step_seed, 1, mutation, &mut branch_edges);
            record_dist_features(&mut freq, sf);
            let _ = global_edges.merge_and_score(&branch_edges);
            let _ = record_dist_extremities(&mut extremities, &step_u, 1, &ds);
            let _ = state_deduper.observe(step_u.semantic_state_hash());
            disk_totals.add(&ds);
            buggify_sweep.merge(&report);
            state_hash = fnv_mix(state_hash, step_u.state_hash());
            u = step_u;
            bursts_done += 1;
        }
        traj += 1;
    }

    DistRunStats {
        bursts: bursts_done,
        cow_forks: 0,
        total_fork_dur: Duration::ZERO,
        median_fork_us: 0.0,
        wall_dur: start.elapsed(),
        feature_freqs: freq,
        final_state_hash: state_hash,
        max_depth_reached: 1,
        depth_histogram: [0, bursts_done, 0, 0, 0, 0],
        covered_edges: global_edges.covered_edges(),
        covered_buckets: global_edges.covered_buckets(),
        edge_digest: global_edges.digest(),
        unique_semantic_states: state_deduper.unique_states(),
        suppressed_duplicate_states: state_deduper.suppressed_duplicates(),
        state_deduper_digest: state_deduper.digest(),
        extremity_watermarks: extremities.max_watermarks().clone(),
        disk_stats: disk_totals,
        buggify_fires: buggify_sweep.total_fires(),
        frontier_records: Vec::new(),
    }
}

/// Recursive mid-run CoW multiverse explorer for the distributed `rtdb-host` cluster.
fn run_distributed_cow_tree(
    master_seed: u64,
    budget_bursts: usize,
    max_depth: u32,
    frontier_file: Option<&Path>,
) -> (DistRunStats, BuggifySweepStats) {
    let start = WallInstant::now();
    let mut freq = [0u64; DIST_FEATURE_COUNT];
    let mut global_edges = EdgeBitmap::new();
    let mut extremities = ExtremityTracker::new();
    let mut state_deduper = StateDeduper::new();
    let mut disk_totals = SimDiskStats::default();
    let buggify_sweep = BuggifySweepStats::new();
    let mut frontier: Vec<DistFrontierEntry> = Vec::with_capacity(MAX_FRONTIER);
    let mut bursts_done = 0usize;
    let mut cow_forks = 0usize;
    let mut total_fork_dur = Duration::ZERO;
    let mut fork_samples_ns: Vec<u64> = Vec::with_capacity(64);
    let mut state_hash = 0xcbf2_9ce4_8422_2325u64;
    let mut max_depth_reached = 0u32;
    let mut depth_histogram = [0usize; 6];

    // Optional warm-start seed selection from persistent JSON frontier corpus.
    let imported = frontier_file
        .and_then(|p| p.exists().then(|| FrontierCorpus::load_from_path(p).ok()).flatten())
        .unwrap_or_else(FrontierCorpus::new);
    let root_seed = imported
        .records_for_suite("sim_tree")
        .first()
        .map(|r| r.lineage.root_seed)
        .unwrap_or_else(|| fnv_mix(master_seed ^ 0x5eed_0001, 1));

    // Phase 1: Bootstrap ONE root distributed cluster mid-run checkpoint (Depth 0).
    let root_universe = DistributedUniverse::bootstrap(root_seed);
    let root_semantic_hash = root_universe.semantic_state_hash();
    let _ = state_deduper.observe(root_semantic_hash);
    frontier.push(DistFrontierEntry {
        semantic_hash: root_semantic_hash,
        feature_mask: 0,
        precursor_mask: root_universe.precursor_mask(),
        progress: root_universe.stage_progress(),
        tree_depth: 0,
        novelty_bonus: 1.0,
        lineage: BranchLineage::root(root_seed),
        universe: root_universe,
        visits: 0,
    });
    depth_histogram[0] = 1;

    // Phase 2: Recursive priority-queue CoW tree climbing (Depth 1 -> max_depth)!
    let mut wave = 0u64;
    while bursts_done < budget_bursts {
        let best_idx = frontier
            .iter()
            .enumerate()
            .filter(|(_, e)| e.tree_depth < max_depth && e.visits < 3)
            .max_by(|(_, a), (_, b)| {
                let sa = dist_frontier_score(a, &freq, &state_deduper);
                let sb = dist_frontier_score(b, &freq, &state_deduper);
                sa.total_cmp(&sb)
                    .then_with(|| a.tree_depth.cmp(&b.tree_depth))
                    .then_with(|| a.visits.cmp(&b.visits).reverse())
            })
            .map(|(i, _)| i);

        let Some(parent_idx) = best_idx else {
            // Re-seed if all existing frontier nodes are saturated.
            let next_root_seed = fnv_mix(master_seed ^ 0x5eed_9999, wave + 1);
            let next_root = DistributedUniverse::bootstrap(next_root_seed);
            let next_semantic_hash = next_root.semantic_state_hash();
            let _ = state_deduper.observe(next_semantic_hash);
            frontier.push(DistFrontierEntry {
                semantic_hash: next_semantic_hash,
                feature_mask: 0,
                precursor_mask: next_root.precursor_mask(),
                progress: next_root.stage_progress(),
                tree_depth: 0,
                novelty_bonus: 1.0,
                lineage: BranchLineage::root(next_root_seed),
                universe: next_root,
                visits: 0,
            });
            depth_histogram[0] += 1;
            wave += 1;
            continue;
        };

        frontier[parent_idx].visits += 1;
        let parent_depth = frontier[parent_idx].tree_depth;
        let parent_precursors = frontier[parent_idx].precursor_mask;
        let parent_progress = frontier[parent_idx].progress;
        let parent_step = frontier[parent_idx].universe.step_count;
        let parent_lineage = frontier[parent_idx].lineage.clone();

        // Pick 3 complementary surgical mutations per wave so each depth fans out cleanly into
        // orthogonal distributed failure modes (e.g. Crash + LoseAck + Partition + Skew + Bitflip).
        let remaining = budget_bursts - bursts_done;
        let fanout = 3usize.min(remaining);
        let child_depth = parent_depth + 1;

        let mut new_children: Vec<DistFrontierEntry> = Vec::new();
        for child_idx in 0..fanout {
            if bursts_done >= budget_bursts {
                break;
            }
            let child_seed = fnv_mix(fnv_mix(master_seed ^ 0xc000_d157, wave), child_idx as u64);
            let mut rng = SplitMix64::new(child_seed);
            let mutation = FaultMutation::from_index((wave as usize) * 3 + child_idx);
            let plan = fault_plan_for_mutation(mutation, &mut rng);

            // True mid-run CoW fork directly from `frontier[parent_idx].universe` (zero replay!).
            let (mut child, fork_dur) = frontier[parent_idx]
                .universe
                .fork_snapshot(child_seed, Some(plan));
            cow_forks += 1;
            total_fork_dur += fork_dur;
            fork_samples_ns.push(fork_dur.as_nanos() as u64);

            let mut branch_edges = EdgeBitmap::new();
            let (step_features, report, ds) =
                child.run_surgical_burst(child_seed, child_depth, mutation, &mut branch_edges);

            let hit_new = record_dist_features(&mut freq, step_features);
            let edge_nov = global_edges.merge_and_score(&branch_edges);
            let ext_nov = record_dist_extremities(&mut extremities, &child, child_depth, &ds);
            let child_semantic_hash = child.semantic_state_hash();
            let state_nov = state_deduper.observe(child_semantic_hash);
            disk_totals.add(&ds);
            buggify_sweep.merge(&report);
            state_hash = fnv_mix(state_hash, child.state_hash());

            bursts_done += 1;
            max_depth_reached = max_depth_reached.max(child_depth);
            depth_histogram[(child_depth as usize).min(5)] += 1;

            let child_precursors = child.precursor_mask();
            let gained_precursor = (child_precursors & !parent_precursors) != 0;
            let gained_progress = child.stage_progress() > parent_progress;
            let discovered_novelty = hit_new
                || (step_features >> DIST_RARE_START) != 0
                || gained_precursor
                || gained_progress
                || edge_nov.is_novel()
                || ext_nov > 0.0
                || state_nov.is_new;

            if discovered_novelty
                && child_depth <= max_depth
                && (!state_nov.skip_frontier || hit_new)
            {
                let child_lineage = parent_lineage.extend(BranchStep {
                    depth: child_depth,
                    step_offset: parent_step,
                    mutation,
                    child_seed,
                });
                let feature_mask = child.active_features | step_features;
                let progress = child.stage_progress();
                new_children.push(DistFrontierEntry {
                    universe: child,
                    semantic_hash: child_semantic_hash,
                    feature_mask,
                    precursor_mask: child_precursors,
                    progress,
                    tree_depth: child_depth,
                    novelty_bonus: edge_nov.score + ext_nov + state_nov.weight,
                    lineage: child_lineage,
                    visits: 0,
                });
            }
        }

        for entry in new_children {
            if frontier.len() < MAX_FRONTIER {
                frontier.push(entry);
            } else {
                let candidate_score = dist_frontier_score(&entry, &freq, &state_deduper);
                let worst_idx = frontier
                    .iter()
                    .enumerate()
                    .min_by(|(_, a), (_, b)| {
                        dist_frontier_score(a, &freq, &state_deduper)
                            .total_cmp(&dist_frontier_score(b, &freq, &state_deduper))
                            .then_with(|| a.tree_depth.cmp(&b.tree_depth))
                    })
                    .map(|(i, _)| i)
                    .unwrap();
                if candidate_score
                    > dist_frontier_score(&frontier[worst_idx], &freq, &state_deduper)
                    || entry.tree_depth > frontier[worst_idx].tree_depth
                {
                    frontier[worst_idx] = entry;
                }
            }
        }
        wave += 1;
    }

    fork_samples_ns.sort_unstable();
    let median_fork_us = if fork_samples_ns.is_empty() {
        0.0
    } else {
        (fork_samples_ns[fork_samples_ns.len() / 2] as f64) / 1_000.0
    };

    let mut frontier_records: Vec<FrontierRecord> = frontier
        .iter()
        .map(|entry| FrontierRecord {
            suite: "sim_tree".into(),
            depth: entry.tree_depth,
            rarity_score_milli: (dist_frontier_score(entry, &freq, &state_deduper).max(0.0)
                * 1000.0) as u64,
            feature_mask: u64::from(entry.feature_mask),
            edge_count: global_edges.covered_edges() as u64,
            lineage: entry.lineage.clone(),
        })
        .collect();
    frontier_records.sort_by(|a, b| {
        b.rarity_score_milli
            .cmp(&a.rarity_score_milli)
            .then_with(|| b.depth.cmp(&a.depth))
    });

    if let Some(path) = frontier_file {
        let mut corpus = if path.exists() {
            FrontierCorpus::load_from_path(path).unwrap_or_else(|_| FrontierCorpus::new())
        } else {
            FrontierCorpus::new()
        };
        corpus.merge_bounded(
            FrontierCorpus {
                version: FRONTIER_CORPUS_VERSION,
                records: frontier_records.clone(),
            },
            MAX_FRONTIER,
        );
        corpus
            .save_to_path(path)
            .expect("save sim_tree frontier corpus");
    }

    (
        DistRunStats {
            bursts: bursts_done,
            cow_forks,
            total_fork_dur,
            median_fork_us,
            wall_dur: start.elapsed(),
            feature_freqs: freq,
            final_state_hash: state_hash,
            max_depth_reached,
            depth_histogram,
            covered_edges: global_edges.covered_edges(),
            covered_buckets: global_edges.covered_buckets(),
            edge_digest: global_edges.digest(),
            unique_semantic_states: state_deduper.unique_states(),
            suppressed_duplicate_states: state_deduper.suppressed_duplicates(),
            state_deduper_digest: state_deduper.digest(),
            extremity_watermarks: extremities.max_watermarks().clone(),
            disk_stats: disk_totals,
            buggify_fires: buggify_sweep.total_fires(),
            frontier_records,
        },
        buggify_sweep,
    )
}

#[test]
fn distributed_cow_multiverse_replays_bit_for_bit_identically() {
    let seed = 0x5173_C000_0000_0007u64;
    let budget = 6usize;
    let (run_a, _) = run_distributed_cow_tree(seed, budget, DEFAULT_MAX_DEPTH, None);
    let (run_b, _) = run_distributed_cow_tree(seed, budget, DEFAULT_MAX_DEPTH, None);

    assert_eq!(run_a.bursts, budget);
    assert_eq!(run_a.bursts, run_b.bursts);
    assert_eq!(run_a.cow_forks, run_b.cow_forks);
    assert_eq!(run_a.final_state_hash, run_b.final_state_hash);
    assert_eq!(run_a.feature_freqs, run_b.feature_freqs);
    assert_eq!(run_a.max_depth_reached, run_b.max_depth_reached);
    assert_eq!(run_a.depth_histogram, run_b.depth_histogram);
    assert_eq!(run_a.disk_stats, run_b.disk_stats);
    assert_eq!(run_a.unique_semantic_states, run_b.unique_semantic_states);
    assert_eq!(
        run_a.suppressed_duplicate_states,
        run_b.suppressed_duplicate_states
    );
    assert_eq!(run_a.state_deduper_digest, run_b.state_deduper_digest);
    assert!(run_a.unique_semantic_states > 0);
    if !sancov_is_compiled() {
        assert_eq!(run_a.edge_digest, run_b.edge_digest);
    }

    eprintln!(
        "sim_tree determinism verified: seed={seed:#018x} bursts={} cow_forks={} (mean={:.1}us median={:.1}us) max_depth={} hist={:?} unique={}/{} rare_hits={} edges={} buckets={} unique_semantic_states={} suppressed_duplicate_states={} hash={:#018x}",
        run_a.bursts,
        run_a.cow_forks,
        run_a.mean_fork_us(),
        run_a.median_fork_us,
        run_a.max_depth_reached,
        run_a.depth_histogram,
        run_a.unique_features(),
        DIST_FEATURE_COUNT,
        run_a.rare_compound_hits(),
        run_a.covered_edges,
        run_a.covered_buckets,
        run_a.unique_semantic_states,
        run_a.suppressed_duplicate_states,
        run_a.final_state_hash,
    );
}

#[test]
fn distributed_cow_multiverse_beats_linear_search_on_compound_faults() {
    let budget: usize = std::env::var("RTDB_SIM_TREE_BUDGET")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12);
    let max_depth: u32 = std::env::var("RTDB_SIM_TREE_MAX_DEPTH")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_MAX_DEPTH);
    let master_seed = 0x5173_D570_2026_0001u64;
    let frontier_env_path = std::env::var(FRONTIER_ENV_VAR)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(std::path::PathBuf::from);

    let lin = run_distributed_linear_search(master_seed, budget);
    let (tree, _) =
        run_distributed_cow_tree(master_seed, budget, max_depth, frontier_env_path.as_deref());

    eprintln!(
        "sim_tree Linear: bursts={} wall={:.2}s unique={}/{} rare_hits={} max_depth={} edges={} buckets={} unique_semantic_states={} suppressed_duplicate_states={}",
        lin.bursts,
        lin.wall_dur.as_secs_f64(),
        lin.unique_features(),
        DIST_FEATURE_COUNT,
        lin.rare_compound_hits(),
        lin.max_depth_reached,
        lin.covered_edges,
        lin.covered_buckets,
        lin.unique_semantic_states,
        lin.suppressed_duplicate_states,
    );
    eprintln!(
        "sim_tree CoW Multiverse: bursts={} cow_forks={} (mean={:.1}us median={:.1}us) wall={:.2}s unique={}/{} rare_hits={} max_depth={} hist={:?} edges={} buckets={} unique_semantic_states={} suppressed_duplicate_states={} sancov={}",
        tree.bursts,
        tree.cow_forks,
        tree.mean_fork_us(),
        tree.median_fork_us,
        tree.wall_dur.as_secs_f64(),
        tree.unique_features(),
        DIST_FEATURE_COUNT,
        tree.rare_compound_hits(),
        tree.max_depth_reached,
        tree.depth_histogram,
        tree.covered_edges,
        tree.covered_buckets,
        tree.unique_semantic_states,
        tree.suppressed_duplicate_states,
        sancov_is_compiled(),
    );
    eprintln!("sim_tree Extremities: {:?}", tree.extremity_watermarks);
    for idx in 0..DIST_FEATURE_COUNT {
        let tag = if idx >= DIST_RARE_START { "RARE" } else { "BASE" };
        eprintln!(
            "  [{tag} {:02}] {:<54} linear={:<4} tree={:<4}",
            idx, DIST_FEATURE_NAMES[idx], lin.feature_freqs[idx], tree.feature_freqs[idx]
        );
    }

    assert_eq!(lin.bursts, budget);
    assert_eq!(tree.bursts, budget);
    assert!(
        tree.max_depth_reached >= 3,
        "distributed CoW multiverse must climb to depth >= 3, got {} (hist={:?})",
        tree.max_depth_reached,
        tree.depth_histogram
    );
    assert!(
        tree.unique_features() >= lin.unique_features(),
        "CoW tree unique distributed features ({}) must be >= linear ({})",
        tree.unique_features(),
        lin.unique_features()
    );
    assert!(
        tree.rare_compound_hits() > lin.rare_compound_hits(),
        "CoW tree rare compound distributed hits ({}) must strictly beat linear ({})",
        tree.rare_compound_hits(),
        lin.rare_compound_hits()
    );
}

#[test]
fn distributed_branch_lineage_shrinks_to_minimal_fault_sequence() {
    let seed = 0x5173_5471_1000_0001u64;
    let frontier_path = std::env::temp_dir().join(format!(
        "rtdb-sim-tree-frontier-{}-{}.json",
        std::process::id(),
        seed
    ));
    let _ = std::fs::remove_file(&frontier_path);

    let (exported_run, _) = run_distributed_cow_tree(seed, 6, 3, Some(&frontier_path));
    assert!(exported_run.max_depth_reached >= 2);
    let corpus = FrontierCorpus::load_from_path(&frontier_path).expect("load exported sim_tree frontier");
    assert!(!corpus.records.is_empty());
    let _ = std::fs::remove_file(&frontier_path);

    // Build a 4-hop distributed lineage and prove shrink_lineage minimizes it down to the exact
    // 2-step fault sequence while replaying each candidate over a real mid-run CoW CellMedia fork!
    let base_universe = DistributedUniverse::bootstrap(seed);
    let full_lineage = BranchLineage {
        root_seed: seed,
        steps: vec![
            BranchStep {
                depth: 1,
                step_offset: 0,
                mutation: FaultMutation::FlipBuggifySite,
                child_seed: 101,
            },
            BranchStep {
                depth: 2,
                step_offset: 1,
                mutation: FaultMutation::CrashBeforeFsync,
                child_seed: 202,
            },
            BranchStep {
                depth: 3,
                step_offset: 2,
                mutation: FaultMutation::RandomDiverge,
                child_seed: 303,
            },
            BranchStep {
                depth: 4,
                step_offset: 3,
                mutation: FaultMutation::PartitionDuringRepair,
                child_seed: 404,
            },
        ],
    };

    let shrunk = shrink_lineage(&full_lineage, &"crash-then-partition-erasure", 0, |candidate| {
        let mut cur = base_universe.fork_snapshot(candidate.root_seed, None).0;
        let mut saw_crash = false;
        let mut saw_both = false;
        for (i, step) in candidate.steps.iter().enumerate() {
            let mut rng = SplitMix64::new(step.child_seed);
            let plan = fault_plan_for_mutation(step.mutation, &mut rng);
            let (mut next, _) = cur.fork_snapshot(step.child_seed, Some(plan));
            let mut edges = EdgeBitmap::new();
            let (sf, _, _) =
                next.run_surgical_burst(step.child_seed, (i + 1) as u32, step.mutation, &mut edges);
            if step.mutation == FaultMutation::CrashBeforeFsync
                && (sf & DistFeature::UnfsyncedKeeperCrashAndStaleEpochFence.bit()) != 0
            {
                saw_crash = true;
            }
            if saw_crash
                && step.mutation == FaultMutation::PartitionDuringRepair
                && (sf & DistFeature::PartitionHealWithConcurrentCompactionAndErasure.bit()) != 0
            {
                saw_both = true;
            }
            cur = next;
        }
        Ok::<_, std::convert::Infallible>(saw_both.then_some("crash-then-partition-erasure"))
    })
    .unwrap();

    assert_eq!(shrunk.steps.len(), 2);
    assert_eq!(shrunk.steps[0].mutation, FaultMutation::CrashBeforeFsync);
    assert_eq!(shrunk.steps[1].mutation, FaultMutation::PartitionDuringRepair);
    eprintln!(
        "sim_tree shrink_lineage verified: {} steps -> {} steps ({})",
        full_lineage.steps.len(),
        shrunk.steps.len(),
        shrunk.format_replay()
    );
}

#[test]
fn sim_tree_seeded_fleet_sweep() {
    let first: u64 = std::env::var("RTDB_SIM_TREE_FIRST")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let count: u64 = std::env::var("RTDB_SIM_TREE_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let budget: usize = std::env::var("RTDB_SIM_TREE_BUDGET")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(9);
    let max_depth: u32 = std::env::var("RTDB_SIM_TREE_MAX_DEPTH")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_MAX_DEPTH);
    let frontier_env_path = std::env::var(FRONTIER_ENV_VAR)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(std::path::PathBuf::from);

    let wall_start = WallInstant::now();
    let seeds: Vec<u64> = (first..first.saturating_add(count)).collect();
    let mut sometimes_map: BTreeMap<String, u64> = BTreeMap::new();
    let mut disk_totals = SimDiskStats::default();
    let buggify_sweep = BuggifySweepStats::new();
    let mut total_cow_forks = 0usize;
    let mut max_depth_overall = 0u32;
    let mut max_edges_overall = 0usize;
    let mut total_unique_semantic_states = 0u64;
    let mut total_suppressed_duplicate_states = 0u64;

    for &seed in &seeds {
        let (stats, buggify) =
            run_distributed_cow_tree(seed, budget, max_depth, frontier_env_path.as_deref());
        total_cow_forks += stats.cow_forks;
        max_depth_overall = max_depth_overall.max(stats.max_depth_reached);
        max_edges_overall = max_edges_overall.max(stats.covered_edges);
        total_unique_semantic_states += stats.unique_semantic_states;
        total_suppressed_duplicate_states += stats.suppressed_duplicate_states;
        disk_totals.add(&stats.disk_stats);
        for (site, s) in buggify.snapshot() {
            let report = BuggifyReport {
                seed,
                sites: BTreeMap::from([(
                    site,
                    rtdb_effects::buggify::SiteStats {
                        active: s.active_seeds > 0,
                        hits: s.hits,
                        fires: s.fires,
                    },
                )]),
            };
            buggify_sweep.merge(&report);
        }
        for (idx, &hits) in stats.feature_freqs.iter().enumerate() {
            if hits > 0 {
                *sometimes_map
                    .entry(DIST_FEATURE_NAMES[idx].to_owned())
                    .or_insert(0) += hits;
            }
        }
        if stats.buggify_fires > 0 {
            *sometimes_map.entry("buggify_fired".to_owned()).or_insert(0) += 1;
        }
    }

    let elapsed_secs = wall_start.elapsed().as_secs_f64();
    let seeds_per_sec = seeds.len() as f64 / elapsed_secs.max(1e-6);
    let buggify_snap = buggify_sweep.snapshot();
    let buggify_total_fires = buggify_sweep.total_fires();

    const REQUIRED: &[&str] = &[
        "failover_during_pending_wal_tail",
        "unfsynced_keeper_crash_and_stale_epoch_fence",
        "partition_heal_with_concurrent_compaction_and_erasure",
        "simdisk_bitflip_and_corrupt_tail_rejection",
        "split_quorum_write_retry_linearizability",
    ];

    if let Ok(path) = std::env::var("RTDB_SIM_TREE_RECEIPT_PATH") {
        let buggify_sites: serde_json::Map<String, serde_json::Value> = buggify_snap
            .iter()
            .map(|(site, s)| {
                (
                    (*site).to_owned(),
                    serde_json::json!({
                        "active_seeds": s.active_seeds,
                        "hits": s.hits,
                        "fires": s.fires,
                    }),
                )
            })
            .collect();
        let receipt = serde_json::json!({
            "suite": "sim_tree",
            "seeds": seeds,
            "seed_count": seeds.len(),
            "elapsed_secs": elapsed_secs,
            "seeds_per_sec": seeds_per_sec,
            "cow_forks": total_cow_forks,
            "max_depth_reached": max_depth_overall,
            "edge_coverage": max_edges_overall,
            "unique_semantic_states": total_unique_semantic_states,
            "suppressed_duplicate_states": total_suppressed_duplicate_states,
            "sancov_compiled": sancov_is_compiled(),
            "sometimes_hits": sometimes_map,
            "coverage_min_seeds": 1,
            "required_gates": REQUIRED,
            "simdisk_stats": {
                "writes": disk_totals.writes,
                "syncs": disk_totals.syncs,
                "crashes": disk_totals.crashes,
                "read_faults": disk_totals.read_faults,
                "misdirected_reads": disk_totals.misdirected_reads,
                "misdirected_writes": disk_totals.misdirected_writes,
                "write_faults": disk_totals.write_faults,
                "partial_write_faults": disk_totals.partial_write_faults,
                "sync_faults": disk_totals.sync_faults,
                "unsynced_writes_dropped": disk_totals.unsynced_writes_dropped,
                "torn_writes_on_crash": disk_totals.torn_writes_on_crash,
                "torn_wal_submissions": disk_totals.torn_wal_submissions,
                "sector_tears_on_crash": disk_totals.sector_tears_on_crash,
                "reordered_writes_on_crash": disk_totals.reordered_writes_on_crash,
                "pending_dir_ops_dropped": disk_totals.pending_dir_ops_dropped,
                "gray_slow_ios": disk_totals.gray_slow_ios,
            },
            "buggify_compiled": rtdb_effects::buggify::is_compiled(),
            "buggify_fires": buggify_total_fires,
            "buggify_sites": buggify_sites,
            "failures": [],
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).unwrap())
            .unwrap_or_else(|e| panic!("failed to write sim_tree receipt to {path}: {e}"));
    }
}
