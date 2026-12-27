//! The distributed `rtdb-host` cluster as a world of the simulation engine.
//!
//! One step boots a control node and two pool nodes over the media that the
//! step before left (six keepers with simulated disks, sealed objects, cell
//! registers and keys). The first node takes over from a killed writer and
//! works under one kind of fault. The second takes over from the first, after
//! the faults healed. Then the step checks linearizability, history, balances
//! and erasure. A copy of the cluster between two steps costs microseconds.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem::ManuallyDrop,
    num::NonZeroU32,
    sync::{Arc, LazyLock, Mutex, OnceLock},
    time::Duration,
};

use dst_engine::{Broken, Choices, Flow, Look, World};
use logkeeper_effects::Skew;
use rtdb_auth::{AccountIncarnation, AuthConfig, ROOT_USERNAME};
use rtdb_columnar::read_value;
use rtdb_effects::{
    deterministic::{
        CallFault, CallPolicy, DEFAULT_EPOCH, FaultPlan, ProcessIdentity, Seed, SiteFilter,
        StreamPolicy, TraceOutcome,
    },
    guidance::FaultMutation,
};
use rtdb_host::{
    assemble::assemble,
    config::NodeConfiguration,
    driver::HostExit,
    handle::HostHandle,
    simulation::{CellMedia, backoff, history_law},
    spec::{ControlSections, NodeSections, ProcessSpec, Role},
};
use rtdb_log::memory::{KeeperMedia, SimDiskFaults, SimDiskStats};
use rtdb_session::{
    session::{AccessSettings, ReadWriteSettings, TransactionSettings},
    txn::ClientKey,
};
use rtdb_store::register::{Db, Pool};
use rtdb_tx_contract::values::TxOp;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue},
    submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term},
};
use rtdb_typed_memory::memory::MemoryDatabase;
use {rtdb_value::{coord::{DatabaseId, LogId}, error::{Anomaly, Code, ConflictKind, Kind, OutcomeEffect, UnavailableKind}, timestamp::Timestamp, value::Value}, rtdb_domain::{scope::DecisionScope, retry_identity::RetryIdentity}};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Abstract cluster protocol states in the RTDB distributed failover formal model:
/// wiped_zones (4) x crashed_zones (4) x ack_settled (2) x erasure_active (2) x fault_class (3) = 192.
pub const MODEL_STATES: u64 = 192;

/// The rare situations by the bit of [`DistFeature`].
const DIST_FEATURE_NAMES: [&str; 10] = [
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
        })],
    };
    let ev = db
        .submit(&req, [3; 32], &DecisionScope::unrestricted(), Timestamp(1))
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
            &DecisionScope::unrestricted(),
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
            &DecisionScope::unrestricted(),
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
        Err(err) if err.code == rtdb_trust::principal::errors::DATABASE_NOT_GRANTED => {}
        Err(err) => return Err(err),
    }
    for delay_ms in [15u64, 30, 60, 120] {
        effects
            .monotonic()
            .sleep(Duration::from_millis(delay_ms))
            .await;
        match server.node().session(catalog, Arc::clone(&principal)) {
            Ok(session) => return Ok((configure(session), None)),
            Err(err) if err.code == rtdb_trust::principal::errors::DATABASE_NOT_GRANTED => {}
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
            ) || err.code == rtdb_trust::principal::errors::DATABASE_NOT_GRANTED;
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
                ) || err.code == rtdb_trust::principal::errors::DATABASE_NOT_GRANTED)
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

/// Attaches `name` to whichever of `(primary, standby)` currently owns it by rendezvous rank in the
/// pool, returning `(attachment, swapped)` where `swapped` is true when `standby` is the owner.
async fn attach_pool_owner_with_retry(
    primary: &HostHandle,
    standby: &HostHandle,
    name: &str,
    phase: &str,
    effects: &rtdb_effects::Effects,
) -> (rtdb_host::handle::Attachment, bool) {
    for attempt in 0..96 {
        match primary.attach(name).await {
            Ok(attachment) => return (attachment, false),
            Err(err) if matches!(err.kind, Kind::Fault(_)) => {
                panic!("attach({name}) in {phase} hit internal fault on attempt {attempt}: {err:?}");
            }
            Err(err) if err.code == rtdb_host::errors::NOT_SERVED => {
                match standby.attach(name).await {
                    Ok(attachment) => return (attachment, true),
                    Err(err2) if matches!(err2.kind, Kind::Fault(_)) => {
                        panic!("attach({name}) standby in {phase} hit internal fault on attempt {attempt}: {err2:?}");
                    }
                    Err(err2) => {
                        let wait = err2
                            .retry_after()
                            .map(|d| d.min(Duration::from_millis(1_200)))
                            .unwrap_or_else(|| backoff::delay(200, attempt));
                        effects.monotonic().sleep(wait).await;
                    }
                }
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
    let err_a = primary.attach(name).await.err();
    let err_b = standby.attach(name).await.err();
    panic!("attach({name}) in {phase} failed on both pool nodes after retries: primary={err_a:?}, standby={err_b:?}");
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
pub struct Cluster {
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
    /// The fault of the last step.
    last: Option<FaultMutation>,
    /// The keepers whose disk was wiped, and those that lost power, one bit for each zone.
    wiped: u32,
    crashed: u32,
}

impl Cluster {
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
            last: None,
            wiped: 0,
            crashed: 0,
        }
    }

    /// True mid-run CoW snapshot of the distributed cluster (`CellMedia::fork_snapshot` +
    /// `MemoryDatabase::fork_snapshot` + `LinearizabilityOracle::clone`) with zero replay from 0.
    fn fork_snapshot(&self, branch_seed: u64, faults: Option<FaultPlan>) -> Self {
        let cell = self
            .cell
            .fork_snapshot(Seed(branch_seed), faults)
            .expect("CellMedia::fork_snapshot");
        let typed_shadow = self.typed_shadow.fork_snapshot();
        let oracle = self.oracle.clone();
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
            last: self.last,
            wiped: self.wiped,
            crashed: self.crashed,
        }
    }

    /// Executes one surgical distributed fault burst directly from the mid-run snapshot, then
    /// verifies linearizability, durability, bitemporal monotonicity, transfer conservation, and
    /// erasure/fencing bounds before leaving the cluster quiescent for deeper CoW branching.
    fn run_surgical_burst(
        &mut self,
        branch_seed: u64,
        mutation: Option<FaultMutation>,
        zone_idx: usize,
    ) {
        let tree_depth = self.step_count + 1;
        let mut rng = SplitMix64::new(branch_seed);
        let effects = self.cell.effects();
        let consultation = self.cell.consultation();
        consultation.set_dynamic_enabled(false);
        let cache_a = tempfile::tempdir().unwrap();
        let cache_b = tempfile::tempdir().unwrap();
        let cache_probe = tempfile::tempdir().unwrap();
        let label = format!(
            "step {tree_depth} ({}, zone {zone_idx}, seed {branch_seed})",
            mutation.map_or("no fault", FaultMutation::as_str),
        );

        let step_idx = self.step_count;

        let step_features = self.cell.block_on(async {
            // The search decides which fault sites fire, but only under the load below.
            rtdb_buggify::set_enabled(false);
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
            let primary_keeper = members[zone_idx].keeper;
            let peer_keeper = members[(zone_idx + 1) % members.len()].keeper;
            let part_keeper = members[(zone_idx + 2) % members.len()].keeper;
            let mut wall_ahead_active: Option<logkeeper_contract::KeeperId> = None;

            match mutation {
                Some(FaultMutation::CrashBeforeFsync) => {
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
                    self.crashed |= 1 << zone_idx;
                    features |= DistFeature::UnfsyncedKeeperCrashAndStaleEpochFence.bit();
                }
                Some(FaultMutation::DelayQuorumPastLease) => {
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
                    self.wiped |= 1 << zone_idx;
                    features |= DistFeature::UnfsyncedKeeperCrashAndStaleEpochFence.bit();
                }
                Some(FaultMutation::BitflipUnflushedTail) => {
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
                            power_loss_ppm: 0,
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

            // Attach whichever pool node owns `simdb` by rendezvous rank (fails over from the killed
            // parent writer's live WAL tail!) and orient `(node_a, node_b)` as `(owner, standby)`.
            let (mut node_a, mut node_a_task, mut node_a_name) = (node_a, node_a_task, node_a_name);
            let (mut node_b, mut node_b_task, mut node_b_name) = (node_b, node_b_task, node_b_name);
            let (att_a, swapped) =
                attach_pool_owner_with_retry(&node_a, &node_b, "simdb", &label, &effects).await;
            if swapped {
                std::mem::swap(&mut node_a, &mut node_b);
                std::mem::swap(&mut node_a_task, &mut node_b_task);
                std::mem::swap(&mut node_a_name, &mut node_b_name);
            }
            let cat_a = att_a.catalog().to_owned();
            self.failover_count += 1;
            features |= DistFeature::FailoverDuringPendingWalTail.bit();

            // Enable dynamic faults & BUGGIFY for the live workload burst.
            consultation.set_dynamic_enabled(true);
            rtdb_buggify::set_enabled(true);

            let part_filter = SiteFilter::for_domain("keeper")
                .with_process(ProcessIdentity::new(node_a_name.clone()))
                .with_detail(format!("keeper/{}", part_keeper.0));
            if mutation == Some(FaultMutation::PartitionDuringRepair) {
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
                Some(FaultMutation::PartitionDuringRepair | FaultMutation::RandomDiverge)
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
                if mutation == Some(FaultMutation::PartitionDuringRepair) {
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
            if mutation == Some(FaultMutation::BitflipUnflushedTail) {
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
            if mutation == Some(FaultMutation::CrashBeforeFsync) {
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
            } else if mutation == Some(FaultMutation::DropCommitAck) {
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

            // The writer holds what a replay of its own log reaches.
            let differences = node_b.simulated_replay_differences(&att_b).await.unwrap();
            assert!(differences.is_empty(), "{label}: the writer and a replay of its log differ in {differences:#?}");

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

            features
        });

        self.step_count += 1;
        self.active_features |= step_features;
        self.last = mutation;
        DISKS.lock().expect("no step panics while it adds").add(&self.cell.keepers().disk_stats());
    }
}

/// What the disks of every step in this process counted.
pub static DISKS: LazyLock<Mutex<SimDiskStats>> = LazyLock::new(Mutex::default);

/// The longest run. One step is a takeover, a fault under load and a second takeover.
pub const DEPTH: u32 = 8;

/// The rare situations that a sweep has to reach.
pub const MUST: &[&str] = &[
    "failover_during_pending_wal_tail",
    "unfsynced_keeper_crash_and_stale_epoch_fence",
    "partition_heal_with_concurrent_compaction_and_erasure",
    "simdisk_bitflip_and_corrupt_tail_rejection",
    "split_quorum_write_retry_linearizability",
];

/// Every run starts from a copy of one cluster, because it takes longer to start than a step.
pub fn start() -> Cluster {
    thread_local! {
        // Never dropped: its runtime cannot stop while the thread gives up its thread locals.
        static ROOT: ManuallyDrop<Cluster> = ManuallyDrop::new(Cluster::bootstrap(1));
    }
    ROOT.with(|root| root.fork_snapshot(1, None))
}

impl World for Cluster {
    fn step(&mut self, choices: &mut Choices) -> Result<Flow, Broken> {
        const FAULTS: [&str; 7] = [
            "none", "CrashBeforeFsync", "DropCommitAck", "DelayQuorumPastLease", "PartitionDuringRepair",
            "BitflipUnflushedTail", "RandomDiverge",
        ];
        let fault = match choices.choose("fault", &FAULTS) {
            0 => None,
            at => FaultMutation::ALL.into_iter().find(|fault| fault.as_str() == FAULTS[at]),
        };
        let zone = choices.pick("zone", 3) as usize;
        // Everything smaller follows from this one: delays, keys, and the calls that fail. Two steps with one seed must
        // not draw the same names, so the step is a part of it.
        let seed = (self.step_count as u64 + 1) << 16 | u64::from(choices.pick("seed", 1 << 16));
        let plan = fault.map_or_else(FaultPlan::empty, |fault| {
            fault_plan_for_mutation(fault, &mut SplitMix64::new(seed))
        });
        let mut next = self.fork_snapshot(seed, Some(plan));
        next.run_surgical_burst(seed, fault, zone);
        let (version, time) = next.oracle.latest_committed();
        choices.say(|| format!("version {version} was the last commit, at {}", time.0));
        *self = next;
        Ok(Flow::Continue)
    }

    fn fork(&self) -> Option<Self> {
        Some(self.fork_snapshot(1, None))
    }

    fn look(&self, look: &mut Look) {
        for (bit, name) in DIST_FEATURE_NAMES.into_iter().enumerate() {
            look.mark(name, self.active_features & (1 << bit) != 0);
        }
        look.mark("the disks of two zones were wiped", self.wiped.count_ones() == 2);
        look.mark("the disk of every zone was wiped", self.wiped.count_ones() == 3);
        look.mark("one zone was wiped and another lost power", self.wiped != 0 && self.crashed & !self.wiped != 0);
        look.place(self.last.map_or(0, |fault| u64::from(fault.tag())));
        look.place(u64::from(self.wiped.count_ones()) << 2 | u64::from(self.crashed.count_ones()));
        look.place(u64::from(self.lose_ack_settled > 0) << 1 | u64::from(self.erasure_cycles > 0));
        let wiped = u64::from(self.wiped.count_ones().min(3));
        let crashed = u64::from(self.crashed.count_ones().min(3));
        let settled = u64::from(self.lose_ack_settled > 0);
        let erased = u64::from(self.erasure_cycles > 0);
        let fault_class = match self.last.map(|fault| fault.tag()) {
            None => 0,
            Some(1 | 2) => 1,
            Some(_) => 2,
        };
        look.model(((((wiped * 4 + crashed) * 2 + settled) * 2 + erased) * 3) + fault_class);
        look.more(self.pending_wal_peak.max(0) as u64);
    }
}
