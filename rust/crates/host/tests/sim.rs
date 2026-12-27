
#![recursion_limit = "256"]

//! Deterministic whole-system simulation scenarios over [`support::CellMedia`] and
//! [`rtdb_host::assemble::assemble`] (Pass O §3.2, N8, N9, N10, X9).
//!
//! Every scenario runs on `DeterministicEffects` with `CellMedia`'s exhaustively decorated
//! `Providers`; fault-free scenarios pass `FaultPlan::empty()`, and fixed fault cases assert both
//! the fault's observable outcome and its replay trace entry.

include!("support/allocator.rs");

#[path = "support/history_law.rs"]
mod history_law;
mod support;
#[path = "support/backoff.rs"]
mod backoff;
#[path = "support/seed.rs"]
mod seed;
#[path = "support/shrink.rs"]
mod shrink;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::{Arc, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use rtdb_auth::{AuthConfig, Secret};
use rtdb_columnar::read_value;
use logkeeper_effects::{Skew, Skewed, WallClock, WallTime};
use rtdb_effects::{buggify::BuggifyConfig, buggify::BuggifyGuard, buggify::BuggifyReport, buggify::BuggifySweepStats, deterministic::CallFault, deterministic::CallPolicy, deterministic::CallRule, deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Occurrence, deterministic::ProcessIdentity, deterministic::Seed, deterministic::SiteFilter, deterministic::StreamPolicy, deterministic::TraceEntry, deterministic::TraceKind, deterministic::TraceOutcome, deterministic::replay};
use rtdb_host::{
    assemble::assemble,
    config::NodeConfiguration,
    driver::HostExit,
    handle::HostHandle,
    memory::MEMORY_CELL,
    providers::Providers,
    spec::{ControlSections, FollowerSections, NodeSections, ProcessSpec, Role, WorkerSections},
};
use rtdb_log::memory::{KeeperMedia, SimDiskFaults};
use rtdb_session::{
    session::{AccessSettings, ReadWriteSettings, TransactionSettings},
    txn::ClientKey,
};
use rtdb_store::register::{Db, Pool, RegisterStore};
use rtdb_tx_contract::values::TxOp;
use rtdb_value::{
    error::{Anomaly, Code, Kind, OutcomeEffect, UnavailableKind},
    timestamp::Timestamp,
    value::Value,
};
use support::CellMedia;

/// Parse the engine defaults once. An explicit nodeId keeps the initializer off the
/// thread entropy stream. Each process still draws exactly one UUID, even on a hit.
fn engine_configuration() -> NodeConfiguration {
    static ENGINE: OnceLock<NodeConfiguration> = OnceLock::new();
    let mut configuration = ENGINE.get_or_init(|| {
        let yaml = rtdb_host::config::yaml::parse_yaml("nodeId: simulation\ncompactor: {threads: 0}").unwrap();
        let mut configuration = NodeConfiguration::from_engine(yaml, std::time::UNIX_EPOCH).unwrap();
        configuration.pgwire = None;
        configuration.grpc = None;
        configuration
    }).clone();
    let id = uuid::Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes());
    configuration.node_id = id.to_string()[..8].to_owned();
    configuration
}

#[test]
fn cached_engine_preserves_process_ids_and_following_entropy() {
    fn sample(build: impl Fn() -> NodeConfiguration) -> (String, String, [u8; 16]) {
        let runtime = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        runtime.block_on(async {
            (build().node_id, build().node_id, rtdb_effects::entropy::random_uuid_bytes())
        })
    }
    let fresh = sample(|| NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("compactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    ).unwrap());
    assert_eq!(sample(engine_configuration), fresh);
    assert_eq!(sample(engine_configuration), fresh);
}

fn minimal_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf) -> ProcessSpec {
    let configuration = engine_configuration();
    let allocation_limit_bytes = 256 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
    ProcessSpec {
        probe: None,
        role: Role::Node(NodeSections {
            configuration,
            allocation_limit_bytes,
            memory,
            limits: cell.limits(),
            scale: rtdb_log::keeper::Scale::default(),
            peer: "127.0.0.1:0".parse().unwrap(),
            client: "127.0.0.1:0".parse().unwrap(),
            local: None,
            advertise_host: None,
            cache_dir,
            local_compaction: true,
            drain_within: rtdb_host::process::DRAIN_WITHIN,
            agent: rtdb_cell::agent::AgentOptions::default(),
            history_policy: rtdb_cell_records::records::HistoryPolicy::default(),
            pool_class: None,
            max_nodes: None,
            follower_read_target: None,
        }),
    }
}

#[test]
fn out_of_order_receipts_resolve_overwrites_at_each_cut() {
    use history_law::{Clause, CutObservation, Linearized, Receipt};
    let receipts = [
        Receipt { key: 1, version: 3, time: 30, value: "new".into() },
        Receipt { key: 2, version: 2, time: 20, value: "other".into() },
        Receipt { key: 1, version: 1, time: 10, value: "old".into() },
    ];
    let early = BTreeMap::from([(1, "old".into())]);
    let latest = BTreeMap::from([(1, "new".into()), (2, "other".into())]);
    let mut law = Linearized {
        receipts: &receipts,
        in_doubt: &BTreeMap::new(),
        reads: vec![CutObservation {
            reader: "early", floor_version: 0, floor_time: 0, cut_version: 1, cut_time: 10, rows: &early,
        }],
        final_read: CutObservation {
            reader: "last", floor_version: 1, floor_time: 10, cut_version: 3, cut_time: 30, rows: &latest,
        },
    };
    law.judge().unwrap();
    law.reads[0].cut_version = 2;
    assert_eq!(law.judge().unwrap_err().clause, Clause::ReadsAtCut);
    law.reads[0].rows = &latest;
    assert_eq!(law.judge().unwrap_err().clause, Clause::ReadsAtCut);
}

#[test]
fn retry_backoff_doubles_then_stays_bounded() {
    assert_eq!([0, 1, 2, 5, 6, u64::MAX].map(|n| backoff::delay(30, n).as_millis()), [30, 60, 120, 960, 1000, 1000]);
}

#[test]
fn component_seeds_are_independent_of_component_order() {
    let base = Seed(27);
    let node = base.component(8);
    let keeper = base.component(6);
    assert_ne!(keeper, node);
    assert_eq!(Seed(27).component(6), keeper);
    assert_eq!(Seed(27).component(8), node);
}

#[test]
fn skewed_wall_clock_tracks_deterministic_auto_advance_and_reanchors_on_restart() {
    let det = DeterministicEffects::with_epoch(
        Seed(0),
        WallTime::from_micros(90_000),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = det.effects();
    let rate = NonZeroU32::new(1_001_000).unwrap();
    det.block_on(async move {
        let clock = Skewed::new(
            Arc::clone(effects.wall()),
            Skew {
                offset_micros: 13,
                rate_ppm: rate,
            },
        );
        effects.monotonic().sleep(Duration::from_secs(2)).await;
        assert_eq!(clock.now(), WallTime::from_micros(2_092_013));

        let restarted = Skewed::new(
            Arc::clone(effects.wall()),
            Skew {
                offset_micros: -17,
                rate_ppm: rate,
            },
        );
        assert_eq!(restarted.now(), WallTime::from_micros(2_089_983));
    });
}

#[test]
fn skewed_wall_clock_preserves_pre_epoch_readings() {
    let det = DeterministicEffects::with_epoch(
        Seed(0),
        WallTime::from_micros(-1_001),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let clock = Skewed::new(Arc::clone(effects.wall()), Skew::NONE);
        assert_eq!(clock.now(), WallTime::from_micros(-1_001));
        effects.monotonic().sleep(Duration::from_millis(1)).await;
        assert_eq!(clock.now(), WallTime::from_micros(-1));
    });
}

#[test]
fn generic_reducer_shrinks_step_sequences_preserving_original_failure() {
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Failure {
        oracle: &'static str,
        operations: Vec<&'static str>,
    }

    let original = Failure {
        oracle: "O-Serving",
        operations: vec!["node-1/stop#1"],
    };
    let reduced = replay::reduce(
        vec!["probe", "original-stop", "partition", "retry"],
        &original,
        |steps| {
            let has = |step| steps.contains(&step);
            Ok::<_, std::convert::Infallible>(Some(Failure {
                oracle: if has("partition") { "O-Serving" } else { "O-Progress" },
                operations: vec![if has("original-stop") {
                    "node-1/stop#1"
                } else {
                    "node-1/stop#2"
                }],
            }))
        },
    )
    .unwrap();

    assert_eq!(reduced, ["original-stop", "partition"]);
}

#[test]
fn register_put_lose_ack_commits_storage_and_records_trace_outcome() {
    let plan = FaultPlan::empty().with_call_rule(CallRule {
        process: Some(ProcessIdentity::new("node-1")),
        domain: "blob".into(),
        operation: Some("create".into()),
        detail: None,
        occurrence: Occurrence::At(0),
        fault: CallFault::LoseAck,
    });
    let cell = CellMedia::new(Seed(41), plan).unwrap();
    let head_key = "head/pool/71/db";
    let payload = Bytes::from_static(b"a hot segment");
    cell.block_on(async {
        let Providers::Node(providers) = cell.providers(ProcessIdentity::new("node-1"), "pool-a").await.unwrap() else {
            panic!("expected node providers");
        };
        let registers = RegisterStore::new(providers.registers.clone());
        let err = registers.create(head_key, payload.clone()).await.unwrap_err();
        assert!(err.to_string().contains("rtdb.blob/ack-lost"), "{err}");
        let observed = registers.get_tagged(head_key).await.unwrap().expect("put committed before ack loss");
        assert_eq!(observed.0, payload);
    });
    assert!(cell.trace().iter().any(|entry| {
        entry.process.as_str() == "node-1"
            && entry.domain == "blob"
            && entry.operation == "create"
            && entry.outcome == TraceOutcome::LoseAck
    }));
}

#[test]
fn keeper_restart_retained_with_skew_and_node_kill_preserve_assembled_cell_lifecycle() {
    let cell = CellMedia::with_epoch(Seed(101), rtdb_effects::deterministic::DEFAULT_EPOCH, FaultPlan::empty()).unwrap();
    let cache = tempfile::tempdir().unwrap();
    let cache_path = cache.path().to_owned();
    cell.block_on(async {
        let members = cell.keepers().members();
        assert_eq!(members.len(), 6);
        // Stop and restart one keeper over Retained media with a constant Skew (within tolerance).
        let target = members[0].keeper;
        assert!(cell.keepers().stop(target));
        cell.keepers()
            .start(
                target,
                KeeperMedia::Retained,
                Skew {
                    offset_micros: 500,
                    rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
                },
            )
            .unwrap();

        let mut control_spec = sim_control_spec(101);
        if let Role::Control(ref mut sections) = control_spec.role {
            sections.genesis_databases.clear();
            sections.clock_bounds = logkeeper_contract::ClockBounds::DEFAULT;
        }
        let (control, control_driver) = assemble(
            control_spec,
            cell.control_providers(ProcessIdentity::new("control")).await.unwrap(),
        )
        .await
        .unwrap();
        let mut control_life = control.lifecycle();
        let control_task = tokio::spawn(control_driver.run());
        control_life.serving().await.unwrap();
        cell.effects().monotonic().sleep(Duration::from_secs(2)).await;

        let providers = cell.providers(ProcessIdentity::new("node-1"), "pool-a").await.unwrap();
        let spec = minimal_node_spec(&cell, cache_path);
        let (handle, driver) = assemble(spec, providers).await.unwrap();
        let mut lifecycle = handle.lifecycle();
        let running = tokio::spawn(driver.run());
        let addresses = lifecycle.serving().await.unwrap();
        assert!(addresses.peer.is_some());
        handle.kill();
        assert_eq!(lifecycle.stopped().await, HostExit::Killed);
        running.await.unwrap().unwrap();
        control.shutdown();
        control_task.await.unwrap().unwrap();
    });
    assert!(cell.trace().iter().any(|entry| entry.process.as_str() == "node-1"));
}

#[test]
fn identical_seed_and_fault_plan_reproduce_identical_decision_traces() {
    let run_once = || {
        let cell = CellMedia::new(Seed(77), FaultPlan::empty()).unwrap();
        cell.block_on(async {
            let Providers::Node(providers) = cell.providers(ProcessIdentity::new("node-1"), "pool-a").await.unwrap() else {
                panic!("expected node providers");
            };
            let registers = RegisterStore::new(providers.registers.clone());
            let _ = registers.create("sim/key", Bytes::from_static(b"v1")).await.unwrap();
            let _ = registers.get_tagged("sim/key").await.unwrap();
        });
        cell.trace()
    };

    assert_eq!(run_once(), run_once());
}

#[test]
fn cell_media_decorates_follower_ingress_and_segment_key_ports() {
    use logkeeper_contract::{ClusterId, GroupId, HeadVersion, Key32, LogId, LogRef, OwnerGroup, ScopeId, SegmentId};

    let refused_code = Code::new(
        "rtdb.test/seg-key-refused",
        Kind::Unavailable(UnavailableKind::Unavailable),
    );
    let plan = FaultPlan::empty()
        .with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("follower-1")),
            domain: "segment-keys".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::Refuse(Anomaly::from_code(refused_code.clone(), "injected segment-key fault")),
        })
        .with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("ingress-1")),
            domain: "blob".into(),
            operation: Some("create".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::LoseAck,
        });

    let cell = CellMedia::new(Seed(53), plan).unwrap();
    cell.block_on(async {
        let Providers::Follower(follower) = cell
            .follower_providers(ProcessIdentity::new("follower-1"), "pool-a")
            .await
            .unwrap()
        else {
            panic!("expected follower providers");
        };
        let log = LogRef {
            cluster: ClusterId::new(MEMORY_CELL).unwrap(),
            owner: GroupId::new(ScopeId::new("memory").unwrap(), OwnerGroup::new("pool-a").unwrap()),
            log: LogId(7),
        };
        let key = Key32::new([0xAB; 32]);
        assert!(follower.segment_keys.create(&log, SegmentId(1), HeadVersion(1), &key).await.is_err());

        let cell_name = rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
        let trust = rtdb_identity::ingress::ClientPoolTrust::new(
            cell_name,
            std::slice::from_ref(cell.client_root()),
        )
        .unwrap();
        let Providers::Ingress(ingress) = cell
            .ingress_providers(ProcessIdentity::new("ingress-1"), trust)
            .await
            .unwrap()
        else {
            panic!("expected ingress providers");
        };
        let registers = RegisterStore::new(ingress.registers.clone());
        let err = registers
            .create("sim/ingress-probe", Bytes::from_static(b"ok"))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("rtdb.blob/ack-lost"), "{err}");
    });

    let trace = cell.trace();
    assert!(trace.iter().any(|entry| {
        entry.process.as_str() == "follower-1"
            && entry.domain == "segment-keys"
            && entry.operation == "create"
            && entry.outcome == TraceOutcome::Refuse(refused_code.name.to_owned())
    }));
    assert!(trace.iter().any(|entry| {
        entry.process.as_str() == "ingress-1"
            && entry.domain == "blob"
            && entry.operation == "create"
            && entry.outcome == TraceOutcome::LoseAck
    }));
}

// -------------------------------------------------------------------------------------------------
// Full-cluster deterministic chaos simulation & strict linearizability/bitemporal oracle.
// -------------------------------------------------------------------------------------------------

struct SimRng(u64);

impl SimRng {
    fn new(seed: Seed) -> Self {
        Self(seed.component(0xC0A0_5000).0)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range_u64(&mut self, lo: u64, hi_inclusive: u64) -> u64 {
        lo + (self.next_u64() % (hi_inclusive - lo + 1))
    }

    fn range_i64(&mut self, lo: i64, hi_inclusive: i64) -> i64 {
        let span = (hi_inclusive - lo) as u64;
        lo + (self.next_u64() % (span + 1)) as i64
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CommittedWrite {
    client: usize,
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
    /// The read as `RTDB.System.Sim.CutObservation` sees it.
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

/// Records what the clients were told; [`Self::verify_strict`] judges it by `RTDB.System.Sim.Linearized`.
#[derive(Default)]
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

    /// `RTDB.System.Sim.Linearized` (`support/history_law.rs`): strictly increasing receipts, no read below its
    /// causal floor, every read exactly its cut up to in-doubt values, and a complete quiescent read.
    fn verify_strict(&self, seed: u64, final_read: &ObservedRead) {
        let receipts: Vec<history_law::Receipt> = self
            .writes
            .iter()
            .map(|w| history_law::Receipt { key: w.key, value: w.value.clone(), version: w.version, time: w.system_time.0 })
            .collect();
        let law = history_law::Linearized {
            receipts: &receipts,
            in_doubt: &self.in_doubt_values,
            reads: self.reads.iter().map(ObservedRead::law).collect(),
            final_read: final_read.law(),
        };
        if let Err(violation) = law.judge() {
            shrink::observe("linearized", 0, (&self.writes, &self.reads, &self.in_doubt_values, final_read));
            panic!("seed {seed}: {violation}");
        }
    }
}

fn sim_auth() -> AuthConfig {
    AuthConfig::SingleRootUser {
        password: Secret::new("secret"),
    }
}

// Node and follower use identical validated engine limits, with independent
// accounting for every process, including replacements after a crash.
const NODE_ALLOCATION: usize = 256 << 20;

fn node_memory(configuration: &NodeConfiguration) -> Arc<rtdb_budget::memory::MemoryBudget> {
    static BYTES: OnceLock<usize> = OnceLock::new();
    let bytes = BYTES.get_or_init(|| configuration.node_options(NODE_ALLOCATION).unwrap().execution_memory_bytes);
    rtdb_budget::memory::MemoryBudget::new(*bytes)
}

fn sim_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf, zone: &str) -> ProcessSpec {
    let mut configuration = engine_configuration();
    configuration.auth = sim_auth();
    let allocation_limit_bytes = NODE_ALLOCATION;
    let memory = node_memory(&configuration);
    let mut agent = rtdb_cell::agent::AgentOptions::default();
    agent.zone = zone.to_owned();
    agent.member_ttl = Duration::from_secs(6);
    agent.job_every = Duration::from_secs(4);
    ProcessSpec {
        probe: None,
        role: Role::Node(NodeSections {
            configuration,
            allocation_limit_bytes,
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

fn sim_follower_spec(cell: &CellMedia, cache_dir: std::path::PathBuf, zone: &str) -> ProcessSpec {
    let mut configuration = engine_configuration();
    configuration.auth = sim_auth();
    let allocation_limit_bytes = NODE_ALLOCATION;
    let memory = node_memory(&configuration);
    ProcessSpec {
        probe: None,
        role: Role::Follower(FollowerSections {
            configuration,
            allocation_limit_bytes,
            memory,
            limits: cell.limits(),
            scale: rtdb_log::keeper::Scale::default(),
            peer: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: zone.to_owned(),
            cache_dir,
            member_ttl: Duration::from_secs(6),
            max_followed: 4,
        }),
    }
}

fn sim_worker_spec(zone: &str) -> ProcessSpec {
    let mut configuration = engine_configuration();
    configuration.auth = sim_auth();
    let memory = configuration.execution_memory(128 << 20).unwrap();
    ProcessSpec {
        probe: None,
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            peer: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: zone.to_owned(),
            member_ttl: Duration::from_secs(6),
        }),
    }
}

fn sim_clock_bounds() -> logkeeper_contract::ClockBounds {
    // Simulated keepers advance strictly on the deterministic virtual monotonic and wall clocks
    // (`SimKeeperStore` passes `clock = None`), so production `ClockBounds::DEFAULT` (500ms behind,
    // 1.5s ahead, 500 ppm) enforces the real X-7 envelope without inflating `Witnessed` intervals
    // and `Seat::settle_live` undecided deadlines to hundreds of virtual seconds.
    logkeeper_contract::ClockBounds::DEFAULT
}

fn sim_control_spec(seed: u64) -> ProcessSpec {
    use rtdb_cell::lifecycle::desk::{GenesisCreator, GenesisDatabase};
    const BASE: u128 = 0x51A0_0000_0000;
    static GENESIS: OnceLock<GenesisDatabase> = OnceLock::new();
    let mut database = GENESIS.get_or_init(|| GenesisDatabase {
        statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        access: GenesisCreator::for_account(rtdb_auth::ROOT_USERNAME, rtdb_domain::tenant::AccountIncarnation::ROOT),
        name: rtdb_cell_records::name::DatabaseName::parse("simdb").unwrap(),
        database_id: Db(uuid::Uuid::from_u128(BASE)),
        pool: Pool::new("pool-a"),
        stale_work_bound_micros: None,
        tenant_grants: None,
        explicit_ceilings: Default::default(),
    }).clone();
    database.database_id = Db(uuid::Uuid::from_u128(BASE + u128::from(seed)));
    ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(),
            operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: vec![database],
            clock_bounds: sim_clock_bounds(),
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            modules: Vec::new(), configured_access: sim_auth(),
        }),
    }
}

async fn try_open_session(
    handle: &HostHandle,
    db_name: &str,
    catalog: &str,
    effects: &rtdb_effects::Effects,
) -> std::result::Result<
    (rtdb_session::session::Session, Option<rtdb_host::handle::Attachment>),
    Anomaly,
> {
    let server = handle.server().expect("node server");
    let principal = server
        .authenticator()
        .verify_password(rtdb_auth::ROOT_USERNAME, "secret")
        .await
        .unwrap();
    let configure = |mut session: rtdb_session::session::Session| {
        // Bound per-statement Submitting retries in virtual time so a transient chaos outage
        // cannot spin virtual time past Logkeeper's X-7 JumpAhead tolerance (240s).
        let _ = session.state_mut().set_parameter("statement_timeout", Some("5s".into()));
        session
    };
    match server.node().session(catalog, Arc::clone(&principal)) {
        Ok(session) => return Ok((configure(session), None)),
        Err(err) if err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED => {}
        Err(err) => return Err(err),
    }

    // Under chaos + parallel CPU contention, a self-seal reopen or transient seat withdrawal can
    // briefly remove `catalog` from the node's local catalog, which SessionPlacement maps to
    // `rtdb.auth/database-not-granted`. Wait briefly for an in-flight reopen to settle without
    // burning excessive virtual time against keeper `MAX_WITNESS_STEP` (600s).
    for delay_ms in [15u64, 30, 60, 120] {
        effects
            .monotonic()
            .sleep(Duration::from_millis(delay_ms))
            .await;
        match server.node().session(catalog, Arc::clone(&principal)) {
            Ok(session) => return Ok((configure(session), None)),
            Err(err) if err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED => {}
            Err(err) => return Err(err),
        }
    }

    // If the seat was withdrawn/parked rather than reopening, re-attach at most once per attempt
    // and hold the returned `Attachment` alive for the duration of the session operation.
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

/// The one key of the logical write `name`. A retry sends these bytes again: another horizon would be another key.
fn write_key(name: &str, effects: &rtdb_effects::Effects) -> ClientKey {
    let mut nonce = [0; 56];
    nonce[..name.len()].copy_from_slice(name.as_bytes());
    ClientKey::until(Timestamp(effects.wall().now().as_micros().saturating_add(2_400_000_000)), &nonce).unwrap()
}

async fn execute_keyed_write(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    sql: &str,
    effects: &rtdb_effects::Effects,
) -> std::result::Result<(u64, Timestamp), Anomaly> {
    execute_keyed_ops_with_attempts(handle, catalog, key, &[sql], effects, 16).await
}

async fn execute_keyed_ops(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    statements: &[&str],
    effects: &rtdb_effects::Effects,
) -> std::result::Result<(u64, Timestamp), Anomaly> {
    execute_keyed_ops_with_attempts(handle, catalog, key, statements, effects, 16).await
}

async fn execute_keyed_ops_with_attempts(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    statements: &[&str],
    effects: &rtdb_effects::Effects,
    max_attempts: u64,
) -> std::result::Result<(u64, Timestamp), Anomaly> {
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
        shrink::observe_bytes("write attempt", attempt, key.as_bytes());
        let active_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", active_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(err);
                    if attempt + 1 == max_attempts { break; }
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
            let needs_reattach = matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable))
                || err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED;
            last_err = Some(err);
            if attempt + 1 == max_attempts { break; }
            effects.monotonic().sleep(backoff::delay(25, attempt)).await;
            if needs_reattach {
                if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                    held_attachment = Some(att);
                }
            }
            continue;
        }
        shrink::observe_bytes("commit", attempt, key.as_bytes());
        match session.state_mut().commit_tx(None).await {
            Ok(rtdb_session::session::CommitResult::Executed(result)) => {
                if let Some(err) = result.error() {
                    if matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable)) {
                        if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                            held_attachment = Some(att);
                        }
                    }
                    if err.effect() == OutcomeEffect::MayHaveApplied {
                        shrink::observe_bytes("in doubt", attempt, key.as_bytes());
                        ever_in_doubt = Some(err.clone());
                    }
                    last_err = Some(err.clone());
                } else {
                    let tx_key = result.tx_key();
                    let version = u64::try_from(tx_key.tx_id.0).unwrap();
                    shrink::observe_bytes("committed", version, key.as_bytes());
                    shrink::observe_bytes("system time", version, &tx_key.system_time.0.to_le_bytes());
                    return Ok((version, tx_key.system_time));
                }
            }
            Ok(other) => panic!("expected synchronous executed commit, got {other:?}"),
            Err(err) => {
                if matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable))
                    || err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED
                {
                    if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                        held_attachment = Some(att);
                    }
                }
                if err.effect() == OutcomeEffect::MayHaveApplied {
                    shrink::observe_bytes("in doubt", attempt, key.as_bytes());
                    ever_in_doubt = Some(err.clone());
                }
                last_err = Some(err);
            }
        }
        if attempt + 1 < max_attempts {
            effects.monotonic().sleep(backoff::delay(30, attempt)).await;
        }
    }
    Err(ever_in_doubt.or(last_err).expect("write failed without error"))
}

async fn linearizable_read_docs(
    handle: &HostHandle,
    catalog: &str,
    reader: &str,
    min_known_version: u64,
    min_known_time: Timestamp,
    effects: &rtdb_effects::Effects,
    consultation: &rtdb_effects::deterministic::Consultation,
) -> ObservedRead {
    let mut last_err: Option<String> = None;
    let mut held_attachment: Option<rtdb_host::handle::Attachment> = None;
    // About 34s of backoff without server hints, within the keeper clock budget.
    const ATTEMPTS: u64 = 40;
    for attempt in 0..ATTEMPTS {
        shrink::observe_bytes("read attempt", attempt, reader.as_bytes());
        let current_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", current_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(format!("open_session: {err:?}"));
                    if attempt + 1 == ATTEMPTS { break; }
                    let delay = err
                        .retry_after()
                        .map(|d| d.min(Duration::from_millis(500)))
                        .unwrap_or_else(|| backoff::delay(30, attempt));
                    effects.monotonic().sleep(delay).await;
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
                shrink::observe_bytes("read cut", cut.basis.position(), reader.as_bytes());
                let mut rows = BTreeMap::new();
                let mut read_ok = true;
                let mut needs_reattach = false;
                while let Some(batch) = match cursor.next_batch().await {
                    Ok(batch) => batch,
                    Err(err) => {
                        needs_reattach = matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable))
                            || err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED;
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
                        shrink::observe("read row", attempt, (reader, id, &val));
                        rows.insert(id, val);
                    }
                }
                if read_ok {
                    shrink::observe_bytes("read complete", attempt, reader.as_bytes());
                    return ObservedRead {
                        reader: reader.to_owned(),
                        min_known_version,
                        min_known_time,
                        cut_version: cut.basis.position(),
                        cut_system_time: cut.recorded_time.unwrap_or(Timestamp::MIN),
                        rows,
                    };
                }
                if needs_reattach {
                    if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                        held_attachment = Some(att);
                    }
                }
            }
            Err(err) => {
                // Before the first write creates `docs`, table-not-found is expected only if min_known_version == 0.
                if min_known_version == 0 && err.to_string().contains("docs") {
                    return ObservedRead {
                        reader: reader.to_owned(),
                        min_known_version: 0,
                        min_known_time: Timestamp::MIN,
                        cut_version: 0,
                        cut_system_time: Timestamp::MIN,
                        rows: BTreeMap::new(),
                    };
                }
                let needs_reattach = matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable))
                    || err.code == rtdb_principal::errors::DATABASE_NOT_GRANTED;
                last_err = Some(format!("query_sql: {err:?}"));
                if needs_reattach {
                    if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                        held_attachment = Some(att);
                    }
                }
            }
        }
        if attempt + 1 < ATTEMPTS {
            effects.monotonic().sleep(backoff::delay(30, attempt)).await;
        }
    }
    let trace = consultation.trace();
    let tail: Vec<_> = trace.iter().rev().take(30).collect();
    panic!("linearizable read '{reader}' could not complete after retries (last_err={last_err:?})\ntrace tail: {tail:#?}");
}

async fn attach_with_retry(
    handle: &HostHandle,
    name: &str,
    phase: &str,
    effects: &rtdb_effects::Effects,
    consultation: &rtdb_effects::deterministic::Consultation,
) -> rtdb_host::handle::Attachment {
    for attempt in 0..96 {
        match handle.attach(name).await {
            Ok(attachment) => return attachment,
            Err(err) if matches!(err.kind, Kind::Fault(_)) => {
                let trace = consultation.trace();
                let tail: Vec<_> = trace
                    .iter()
                    .filter(|e| e.process.as_str() == "node-2")
                    .rev()
                    .take(20)
                    .collect();
                panic!("attach({name}) in {phase} hit internal fault on attempt {attempt}: {err:?}\nnode-2 trace tail: {tail:#?}");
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
    let trace = consultation.trace();
    let tail: Vec<_> = trace
        .iter()
        .filter(|e| e.process.as_str() == "node-2")
        .rev()
        .take(20)
        .collect();
    handle.attach(name).await.unwrap_or_else(|err| {
        panic!("attach({name}) in {phase} failed after retries: {err:?}\nnode-2 trace tail: {tail:#?}")
    })
}

struct ChaosRunOutcome {
    writes: Vec<CommittedWrite>,
    reads: Vec<ObservedRead>,
    final_rows: BTreeMap<i64, String>,
    trace: Vec<TraceEntry>,
    sometimes_hits: BTreeSet<String>,
    buggify: BuggifyReport,
    disk_stats: rtdb_log::memory::SimDiskStats,
}

/// Derives a per-seed harsh `SimDiskFaults` profile exercising real keeper disk `EIO`/`ENOSPC`,
/// partial writes, sync `EIO`, buffered + 4 KiB multi-sector WAL tears, and crash-time write
/// reordering inside Logkeeper's production `SimKeeperStore`.
fn harsh_sim_disk_faults(rng: &mut SimRng) -> SimDiskFaults {
    SimDiskFaults {
        enabled: true,
        fail_before_write_ppm: rng.range_u64(1, 3) as u32,
        fail_partial_write_ppm: rng.range_u64(1, 2) as u32,
        fail_before_sync_ppm: rng.range_u64(1, 3) as u32,
        power_loss_ppm: 0,
        fail_on_read_ppm: rng.range_u64(1, 2) as u32,
        // Pinned SimDisk::chance_ppm draws below 1,000, so 5 means 5,000 parts per million.
        misdirected_io_ppm: 5,
        crash_tear_tail_ppm: rng.range_u64(500, 800) as u32,
        crash_reorder_ppm: rng.range_u64(400, 700) as u32,
        read_max_delay_us: 400,
        write_max_delay_us: 900,
        sync_max_delay_us: 2_000,
        gray_slow_ppm: rng.range_u64(15, 35) as u32,
        slow_delay_us: 15_000,
    }
}

fn build_chaos_plan(seed: u64, rng: &mut SimRng) -> FaultPlan {
    let injected_err = Anomaly::from_code(
        Code::new(
            "rtdb.sim/injected-unavailable",
            Kind::Unavailable(UnavailableKind::Unavailable),
        ),
        "seeded chaos refusal",
    );
    let target_keeper = format!("keeper/{}", rng.range_u64(1, 6));
    // Five fault profiles rotate by seed (with per-seed swarm jitter) to stress every decorated boundary:
    // 0: balanced full-stack, 1: storage+registers+keys storm, 2: keeper+network+segment-keys storm,
    // 3: skew+failover+gray-latency, 4: boundary-cut + storage/register/key storm + stream fragmentation.
    let (keeper_scale, blob_scale, reg_scale, key_scale, net_sever_ppm, gray_scale, frag_ppm) = match seed % 5 {
        0 => (1u32, 1u32, 1u32, 1u32, 8_000u32, 1u32, 15_000u32),
        1 => (1, 2, 2, 2, 5_000, 2, 10_000),
        2 => (2, 1, 1, 2, 15_000, 1, 30_000),
        3 => (2, 2, 1, 1, 10_000, 3, 20_000),
        _ => (1, 2, 2, 2, 12_000, 2, 25_000),
    };
    let keeper_delay_ppm = rng.range_u64(35_000, 100_000) as u32;
    let keeper_lose_ack_ppm = (rng.range_u64(12_000, 35_000) as u32).saturating_mul(keeper_scale);
    let keeper_refuse_ppm = (rng.range_u64(12_000, 35_000) as u32).saturating_mul(keeper_scale);
    let net_delay_ppm = rng.range_u64(25_000, 75_000) as u32;
    let gray_ppm = (rng.range_u64(4_000, 12_000) as u32).saturating_mul(gray_scale);

    FaultPlan::empty()
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                .with_refuse(keeper_refuse_ppm, injected_err.clone())
                .with_lose_ack(keeper_lose_ack_ppm)
                .with_delay(
                    keeper_delay_ppm,
                    Duration::from_millis(2),
                    Duration::from_millis(12),
                )
                .with_gray_delay(gray_ppm, Duration::from_millis(45), Duration::from_millis(180)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("registers").with_operation("put"))
                .with_refuse((rng.range_u64(4_000, 15_000) as u32).saturating_mul(reg_scale), injected_err.clone())
                .with_lose_ack((rng.range_u64(4_000, 15_000) as u32).saturating_mul(reg_scale))
                .with_delay(rng.range_u64(15_000, 45_000) as u32, Duration::from_millis(1), Duration::from_millis(8))
                .with_gray_delay(gray_ppm, Duration::from_millis(45), Duration::from_millis(150)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("registers").with_operation("get"))
                .with_refuse((rng.range_u64(3_000, 12_000) as u32).saturating_mul(reg_scale), injected_err.clone())
                .with_delay(rng.range_u64(15_000, 40_000) as u32, Duration::from_millis(1), Duration::from_millis(6)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("read"))
                .with_delay(
                    rng.range_u64(15_000, 50_000) as u32,
                    Duration::from_millis(1),
                    Duration::from_millis(8),
                )
                .with_gray_delay(gray_ppm, Duration::from_millis(45), Duration::from_millis(160)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("create"))
                .with_refuse((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale), injected_err.clone())
                .with_lose_ack((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale))
                .with_delay(rng.range_u64(20_000, 60_000) as u32, Duration::from_millis(1), Duration::from_millis(10))
                .with_gray_delay(gray_ppm, Duration::from_millis(45), Duration::from_millis(160)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("replace"))
                .with_refuse((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale), injected_err.clone())
                .with_lose_ack((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("get_tagged"))
                .with_refuse((rng.range_u64(2_000, 10_000) as u32).saturating_mul(blob_scale), injected_err.clone())
                .with_delay(rng.range_u64(15_000, 50_000) as u32, Duration::from_millis(1), Duration::from_millis(8)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("segment-keys").with_operation("get"))
                .with_refuse((rng.range_u64(1_500, 4_500) as u32).saturating_mul(key_scale), injected_err.clone())
                .with_delay(rng.range_u64(10_000, 35_000) as u32, Duration::from_millis(1), Duration::from_millis(6)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("key-service").with_operation("unwrap"))
                .with_refuse((rng.range_u64(3_000, 12_000) as u32).saturating_mul(key_scale), injected_err)
                .with_delay(rng.range_u64(10_000, 35_000) as u32, Duration::from_millis(1), Duration::from_millis(6)),
        )
        .with_stream_policy(
            StreamPolicy::new(SiteFilter::for_domain("network"))
                .with_sever(net_sever_ppm)
                .with_delay(
                    net_delay_ppm,
                    Duration::from_millis(1),
                    Duration::from_millis(6),
                )
                .with_fragment(frag_ppm, 1, 64),
        )
}

async fn assemble_with_retry<F, Fut>(
    make_spec: impl Fn() -> ProcessSpec,
    make_providers: F,
    effects: &rtdb_effects::Effects,
    label: &str,
) -> (HostHandle, rtdb_host::driver::HostDriver)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = rtdb_value::error::Result<Providers>>,
{
    let mut last_err = None;
    for attempt in 1..=20u64 {
        match assemble(make_spec(), make_providers().await.unwrap()).await {
            Ok(assembled) => return assembled,
            Err(error)
                if attempt < 20
                    && error.is(&Kind::Unavailable(UnavailableKind::Unavailable)) =>
            {
                last_err = Some(error);
                effects.monotonic().sleep(backoff::delay(500, attempt - 1)).await;
            }
            Err(error) => panic!("assemble({label}) failed on attempt {attempt}: {error:?}"),
        }
    }
    panic!("assemble({label}) exhausted retries: {last_err:?}");
}

async fn exercise_local_cache_faults(node: &HostHandle, seed: u64) {
    use rtdb_blob::{BlobStore as _, IoRegion, ObjectKey, ReadContext, memory::MemoryBlobStore};
    use rtdb_read_tiers::{ReadTiers, disk_cache::CacheIo};

    let cache = node.server().unwrap().disk_cache().expect("node disk cache");
    let namespace = ObjectKey::new("sim-cache").unwrap();
    let key = ObjectKey::new(format!("sealed-{seed}")).unwrap();
    let local = namespace.join(&key).unwrap();
    let barrier = ObjectKey::new("sim-cache/barrier").unwrap();
    let provider = MemoryBlobStore::new("sim-cache");
    let bytes = Bytes::copy_from_slice(&seed.to_le_bytes());
    provider.create(&key, bytes.clone()).await.unwrap();
    let tiers = ReadTiers::new(Arc::clone(cache), namespace, provider, IoRegion::new(Arc::clone(cache.monotonic())));

    // Invalidation of a different key waits behind queued writes on the same cache writer.
    cache.fail_next_io(&local, CacheIo::Write);
    let unkept = cache.traffic().unkept_bytes;
    tiers.keep(&key, &bytes);
    cache.invalidate(&barrier).await.unwrap();
    assert!(!tiers.holds(&key));
    assert!(cache.traffic().unkept_bytes >= unkept + bytes.len() as u64);

    tiers.keep(&key, &bytes);
    cache.invalidate(&barrier).await.unwrap();
    assert_eq!(tiers.local(&key).await, Some(bytes.clone()));
    cache.fail_next_io(&local, CacheIo::Read);
    let misses = cache.traffic().misses;
    assert_eq!(tiers.read_whole(&key, &ReadContext::foreground()).await.unwrap(), bytes);
    assert!(cache.traffic().misses > misses);

    cache.fail_next_io(&local, CacheIo::Sync);
    assert!(matches!(cache.invalidate(&local).await, Err(rtdb_blob::Error::Io { .. })));
    assert!(!tiers.holds(&key));
    cache.invalidate(&local).await.unwrap();
}

fn run_full_cluster_chaos_seed(seed: u64, epoch: WallTime) -> ChaosRunOutcome {
    run_masked_cluster(seed, epoch, std::env::var_os("RTDB_SIM_CALM_DISK").is_none(), shrink::Mask::All)
}

// Keep bootstrap, takeover, settlement and the final oracles fixed.
// Fault actions precede three clients' insert/read/insert/read/transfer and insert/update/read/transfer.
const CLIENTS: usize = 3;
const PHASE1: u64 = 9;
const PHASE3: u64 = PHASE1 + CLIENTS as u64 * 5;
const CLUSTER_STEPS: u64 = PHASE3 + CLIENTS as u64 * 4;

fn phase1_ops(mask: &shrink::Mask, client: usize) -> [bool; 5] {
    mask.steps(PHASE1 + client as u64 * 5)
}

fn phase3_ops(mask: &shrink::Mask, client: usize) -> [bool; 4] {
    mask.steps(PHASE3 + client as u64 * 4)
}

fn run_masked_cluster(seed: u64, epoch: WallTime, harsh_disk: bool, mask: shrink::Mask) -> ChaosRunOutcome {
    let [dynamic, disk, buggify, cache, controls, wall_ahead, minor_skew, partition, crash] = mask.steps::<9>(0);
    let mut rng = SimRng::new(Seed(seed));
    let plan = build_chaos_plan(seed, &mut rng);
    let plan = if dynamic { plan } else { FaultPlan::empty() };
    let cell = CellMedia::with_epoch_and_clock_bounds(Seed(seed), epoch, sim_clock_bounds(), plan).unwrap();
    let effects = cell.effects();
    let consultation = cell.consultation();

    // Pause dynamic faults during initial cluster bootstrap so Control + Nodes + Follower + Worker register cleanly.
    consultation.set_dynamic_enabled(false);

    let cache_n1 = tempfile::tempdir().unwrap();
    let cache_n2 = tempfile::tempdir().unwrap();
    let cache_f1 = tempfile::tempdir().unwrap();

    let buggify_cfg = BuggifyConfig::swarm_for_seed(seed);
    let (writes, reads, final_rows, mut sometimes_hits, buggify) = cell.block_on(async {
        let buggify_guard = BuggifyGuard::enter(seed, buggify_cfg);
        rtdb_effects::buggify::set_enabled(false);
        let mut sometimes_hits = BTreeSet::new();
        let members = cell.keepers().members();
        assert_eq!(members.len(), 6, "expected 6-keeper 3-zone cluster");

        let (control, control_driver) = assemble(
            sim_control_spec(seed),
            cell.control_providers(ProcessIdentity::new("control"))
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let control_task = tokio::spawn(control_driver.run());
        // Let Control's membership agent and peer listener start before nodes register receipt policy
        // (cannot await `control.lifecycle().serving()` here because `genesis_databases` waits for pool-a).
        effects.monotonic().sleep(Duration::from_secs(2)).await;

        let (node1, node1_driver) = assemble_with_retry(
            || sim_node_spec(&cell, cache_n1.path().to_owned(), "zone-a"),
            || cell.providers(ProcessIdentity::new("node-1"), "pool-a"),
            &effects,
            "node-1",
        )
        .await;
        let node1_task = tokio::spawn(node1_driver.run());

        // Bring up standby writer node-2 in the same pool for mid-run failover takeover.
        let (node2, node2_driver) = assemble_with_retry(
            || sim_node_spec(&cell, cache_n2.path().to_owned(), "zone-b"),
            || cell.providers(ProcessIdentity::new("node-2"), "pool-a"),
            &effects,
            "node-2",
        )
        .await;
        let node2_task = tokio::spawn(node2_driver.run());

        let (follower1, follower1_driver) = assemble(
            sim_follower_spec(&cell, cache_f1.path().to_owned(), "zone-c"),
            cell.follower_providers(ProcessIdentity::new("follower-1"), "pool-a")
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let follower1_task = tokio::spawn(follower1_driver.run());

        let (worker1, worker1_driver) = assemble(
            sim_worker_spec("zone-a"),
            cell.worker_providers(ProcessIdentity::new("worker-1"), "pool-a")
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let worker1_task = tokio::spawn(worker1_driver.run());

        let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
        let log_phase = |msg: &str| {
            shrink::observe("cluster", 0, msg);
            if verbose {
                eprintln!("[sim seed={seed}] {msg}");
            }
        };
        log_phase("bootstrap start");
        node1.lifecycle().serving().await.unwrap();
        node2.lifecycle().serving().await.unwrap();
        follower1.lifecycle().serving().await.unwrap();
        worker1.lifecycle().serving().await.unwrap();
        control.lifecycle().serving().await.unwrap();

        let att1 = attach_with_retry(&node1, "simdb", "phase1-node1", &effects, &consultation).await;
        let catalog = att1.catalog().to_owned();
        log_phase("node1 attached");

        let mut oracle = LinearizabilityOracle::default();
        let mut unsettled: Vec<(usize, i64, String, ClientKey, String)> = Vec::new();

        // Seed initial index, transfer accounts, and boot row before concurrent chaos begins.
        execute_keyed_write(
            &node1,
            &catalog,
            &write_key(&format!("s{seed}-idx"), &effects),
            "CREATE INDEX docs_val ON docs (val, _id)",
            &effects,
        )
        .await
        .unwrap();
        execute_keyed_write(
            &node1,
            &catalog,
            &write_key(&format!("s{seed}-acct"), &effects),
            "INSERT INTO acct (_id, bal) VALUES (1, 100), (2, 100), (3, 100)",
            &effects,
        )
        .await
        .unwrap();
        let init_sql = format!("INSERT INTO docs (_id, val) VALUES (0, 'boot-{seed}')");
        let (v0, t0) = execute_keyed_write(&node1, &catalog, &write_key(&format!("s{seed}-boot"), &effects), &init_sql, &effects)
            .await
            .unwrap();
        oracle.record_write(CommittedWrite {
            client: 0,
            key: 0,
            value: format!("boot-{seed}"),
            version: v0,
            system_time: t0,
        });

        // Draw the same profile when shrinking away disk faults so subsequent skew draws stay aligned.
        let faults = harsh_sim_disk_faults(&mut rng);
        let inject_disk = harsh_disk && disk;
        if harsh_disk && cache {
            exercise_local_cache_faults(if seed % 2 == 0 { &node1 } else { &node2 }, seed).await;
            sometimes_hits.insert("local_cache_io_faults_recovered".to_owned());
        }
        if harsh_disk && controls {
            // Use known-good boot images before any live disk can suffer a misdirected write.
            for member in &members {
                let report = cell.keepers().verify_corrupt_controls(member.keeper).unwrap_or_else(|err| {
                    panic!("seed {seed}: keeper {:?} negative controls: {err:?}", member.keeper)
                });
                if report.closed_wal > 0 && report.slot_total() > 0 {
                    sometimes_hits.insert("simdisk_bitflip_rejected".to_owned());
                    break;
                }
            }
        }
        if inject_disk {
            // X-10 (`f = 1`): healthy zones still experience realistic latency jitter and gray
            // slow I/O, while destructive disk EIO, partial writes, sync failures, read EIO, and
            // misdirected I/O stay scoped to the single faulted zone (`wall_ahead_keeper` +
            // `same_zone_keeper`) so 2-of-3 quorum durability (including durable time reservations)
            // cannot lose two zones simultaneously.
            cell.keepers().set_disk_faults(SimDiskFaults {
                enabled: true,
                fail_before_write_ppm: 0,
                fail_partial_write_ppm: 0,
                fail_before_sync_ppm: 0,
                power_loss_ppm: 0,
                fail_on_read_ppm: 0,
                misdirected_io_ppm: 0,
                crash_tear_tail_ppm: 0,
                crash_reorder_ppm: 0,
                ..faults
            });
        }
        consultation.set_dynamic_enabled(true);
        rtdb_effects::buggify::set_enabled(buggify);

        let wall_ahead_zone_idx = (rng.next_u64() % 3) as usize;
        let wall_ahead_keeper = members[wall_ahead_zone_idx].keeper;
        // Reserve 25% of seeds (`seed % 4 == 0`) with `wall_ahead_keeper` on its original
        // `StoreIncarnation` so `same_zone_keeper` can take permanent `misdirected_io_ppm` on live
        // segments without losing both Zone `Z0` keepers for `Placement::Static` 3-zone `genesis`.
        let apply_wall_ahead = wall_ahead && (!inject_disk || seed % 4 != 0);
        let ahead = Skew {
            offset_micros: rng.range_i64(250_000_000, 300_000_000),
            rate_ppm: NonZeroU32::new(rng.range_u64(1_000_000, 1_000_400) as u32).unwrap(),
        };
        if apply_wall_ahead {
            // Fresh media avoids a local JumpAhead refusal before the quorum can exclude this outlier.
            assert!(cell.keepers().stop(wall_ahead_keeper));
            cell.keepers().start(wall_ahead_keeper, KeeperMedia::Fresh, ahead).unwrap();
            sometimes_hits.insert("wall_ahead_keeper_excluded".to_owned());
        }

        let minor_skew_keeper = members[(wall_ahead_zone_idx + 1) % members.len()].keeper;
        let minor = Skew {
            offset_micros: rng.range_i64(-350, 350),
            rate_ppm: NonZeroU32::new(rng.range_u64(999_500, 1_000_500) as u32).unwrap(),
        };
        if minor_skew {
            assert!(cell.keepers().stop(minor_skew_keeper));
            cell.keepers().start(minor_skew_keeper, KeeperMedia::Retained, minor).unwrap();
        }

        let same_zone_keeper = members[(wall_ahead_zone_idx + 3) % members.len()].keeper;
        if inject_disk {
            // X-10 (`f = 1` per zone): `wall_ahead_keeper` and `same_zone_keeper` share Zone `Z0`.
            // When `apply_wall_ahead` wipes `wall_ahead_keeper` onto `Fresh` media (rotating its
            // `StoreIncarnation` away from boot's `Placement::Static`), `same_zone_keeper` is the
            // sole Zone `Z0` keeper usable for 3-zone `genesis`: give it all recoverable disk
            // faults (write/partial-write/sync/read EIO + crash tears/reordering) while keeping
            // permanent `misdirected_io_ppm` on `wall_ahead_keeper` only so Zone `Z0` never loses
            // both keepers simultaneously. When `!apply_wall_ahead`, `same_zone_keeper` takes full
            // `faults` while `wall_ahead_keeper` keeps `misdirected_io_ppm = 0`.
            assert!(cell.keepers().set_replica_disk_faults(
                wall_ahead_keeper,
                if apply_wall_ahead {
                    faults
                } else {
                    SimDiskFaults { misdirected_io_ppm: 0, ..faults }
                },
            ));
            assert!(cell.keepers().set_replica_disk_faults(
                same_zone_keeper,
                if apply_wall_ahead {
                    SimDiskFaults { misdirected_io_ppm: 0, ..faults }
                } else {
                    faults
                },
            ));
        }

        // Phase 1: Concurrent multi-client writes & linearizable reads on node-1 under dynamic faults + runtime partition.
        let part_keeper_id = members[(wall_ahead_zone_idx + 2) % members.len()].keeper.0;
        let part_filter = SiteFilter::for_domain("keeper")
            .with_process(ProcessIdentity::new("node-1"))
            .with_detail(format!("keeper/{part_keeper_id}"));
        if partition {
            consultation.partition_call(
                part_filter.clone(),
                CallFault::Refuse(Anomaly::from_code(
                    Code::new(
                        "rtdb.sim/runtime-partition",
                        Kind::Unavailable(UnavailableKind::Unavailable),
                    ),
                    "transient keeper partition",
                )),
            );
        }

        let mut phase1_tasks = tokio::task::JoinSet::new();
        for client_id in 0..CLIENTS {
            let ops = phase1_ops(&mask, client_id);
            if !ops.contains(&true) {
                continue;
            }
            let h = node1.clone();
            let cat = catalog.clone();
            let eff = effects.clone();
            let cons = consultation.clone();
            phase1_tasks.spawn(async move {
                shrink::observe("phase1", client_id as u64, ());
                let mut local_writes = Vec::new();
                let mut local_reads = Vec::new();
                let mut local_unsettled = Vec::new();
                let mut last_ver = 0u64;
                let mut last_ts = Timestamp::MIN;
                for seq in 0..2usize {
                    if ops[2 * seq] {
                        let key = (client_id as i64) * 100 + seq as i64 + 1;
                        let val = format!("p1-s{seed}-c{client_id}-k{key}");
                        let nonce = write_key(&format!("s{seed}-p1-c{client_id}-seq{seq}"), &eff);
                        let sql = format!("INSERT INTO docs (_id, val) VALUES ({key}, '{val}')");
                        match execute_keyed_write(&h, &cat, &nonce, &sql, &eff).await {
                            Ok((ver, ts)) => {
                                last_ver = last_ver.max(ver);
                                last_ts = last_ts.max(ts);
                                local_writes.push(CommittedWrite {
                                    client: client_id,
                                    key,
                                    value: val,
                                    version: ver,
                                    system_time: ts,
                                });
                            }
                            Err(err) => {
                                if err.effect() == OutcomeEffect::MayHaveApplied {
                                    local_unsettled.push((client_id, key, val, nonce, sql));
                                }
                            }
                        }
                    }
                    if ops[2 * seq + 1] {
                        let read = linearizable_read_docs(
                            &h,
                            &cat,
                            &format!("p1-c{client_id}-r{seq}"),
                            last_ver,
                            last_ts,
                            &eff,
                            &cons,
                        )
                        .await;
                        last_ver = last_ver.max(read.cut_version);
                        last_ts = last_ts.max(read.cut_system_time);
                        local_reads.push(read);
                    }
                }
                if ops[4] {
                    // Multi-statement atomic transfer under chaos on node-1.
                    let from = (client_id as i64 % 3) + 1;
                    let to = ((client_id as i64 + 1) % 3) + 1;
                    let debit = format!("UPDATE acct SET bal = bal - 5 WHERE _id = {from}");
                    let credit = format!("UPDATE acct SET bal = bal + 5 WHERE _id = {to}");
                    let xfer_key = write_key(&format!("s{seed}-p1-c{client_id}-xfer"), &eff);
                    let _ = execute_keyed_ops(&h, &cat, &xfer_key, &[&debit, &credit], &eff).await;
                }
                (local_writes, local_reads, local_unsettled)
            });
        }

        if partition {
            // Heal the transient single-keeper partition mid-phase so clients experience both partition and recovery.
            effects.monotonic().sleep(Duration::from_millis(80)).await;
            consultation.heal_call(&part_filter);
            sometimes_hits.insert("runtime_partition_healed".to_owned());
        }

        log_phase("phase1 joining");
        while let Some(joined) = phase1_tasks.join_next().await {
            let (ws, rs, us) = joined.unwrap();
            for w in ws {
                oracle.record_write(w);
            }
            for r in rs {
                oracle.record_read(r);
            }
            for (c, k, v, n, s) in us {
                oracle.record_in_doubt(k, v.clone());
                unsettled.push((c, k, v, n, s));
            }
        }
        log_phase("phase1 done, killing node1");

        // Phase 2: Kill writer node-1 mid-run, advance past member_ttl + 2q, failover takeover onto node-2!
        let (pre_kill_ver, pre_kill_ts) = oracle.latest_committed();
        drop(att1);
        let mut node1_life = node1.lifecycle();
        node1.kill();
        assert_eq!(node1_life.stopped().await, HostExit::Killed);
        node1_task.await.unwrap().unwrap();
        log_phase("node1 killed");

        if apply_wall_ahead {
            // Wipe and restart the WallAhead keeper over Fresh media at Skew::NONE to exercise LK-4
            // silent empty restart + quorum repair while returning it cleanly to nominal clock tolerance.
            log_phase("stopping wall_ahead_keeper");
            assert!(cell.keepers().stop(wall_ahead_keeper));
            log_phase("starting wall_ahead_keeper (Fresh)");
            cell.keepers()
                .start(wall_ahead_keeper, KeeperMedia::Fresh, Skew::NONE)
                .unwrap();
            if inject_disk {
                // Fresh media inherits only the cluster's transient faults; keep
                // `misdirected_io_ppm = 0` on `same_zone_keeper` until Phase 2 takeover completes
                // so `node-2` always has a live Zone `Z0` keeper matching boot's `Placement::Static`
                // for 3-zone `genesis` (`wall_ahead_keeper`'s `Fresh` wipe rotated its incarnation).
                assert!(cell.keepers().set_replica_disk_faults(wall_ahead_keeper, faults));
                assert!(cell.keepers().set_replica_disk_faults(
                    same_zone_keeper,
                    SimDiskFaults { misdirected_io_ppm: 0, ..faults },
                ));
            }
        }

        // Advance virtual time past member_ttl (6s) + 2q (2s) + keeper silence guard (`quiet_ms = 1000ms`),
        // with one harness deadline. Keep the surviving members' renewals and the decorated
        // port calls between now and expiry in the raw replay trace.
        log_phase("before 10s sleep");
        effects.monotonic().sleep(Duration::from_secs(10)).await;
        log_phase("after 10s sleep");

        log_phase("phase2 attaching node2");
        let att2 = attach_with_retry(&node2, "simdb", "phase2-node2", &effects, &consultation).await;
        log_phase("phase2 node2 attached");
        let catalog2 = att2.catalog().to_owned();
        let post_takeover_read = linearizable_read_docs(
            &node2,
            &catalog2,
            "post-takeover",
            pre_kill_ver,
            pre_kill_ts,
            &effects,
            &consultation,
        )
        .await;
        let post_takeover_keys: Arc<std::collections::BTreeSet<i64>> =
            Arc::new(post_takeover_read.rows.keys().copied().collect());
        shrink::observe("takeover", 0, &post_takeover_read);
        oracle.record_read(post_takeover_read);

        // Phase 3: Post-takeover chaos with a TigerBeetle-style un-fsynced keeper crash (discarding deferred
        // un-fsynced `SealNoted` tail events while preserving fsynced WAL prefix) + concurrent inserts & updates on node-2.
        sometimes_hits.insert("failover_completed".to_owned());
        if crash {
            let second_restart_keeper = same_zone_keeper;
            shrink::observe_bytes("crash", 0, &second_restart_keeper.0.to_le_bytes());
            let crash_skew = Skew {
                offset_micros: rng.range_i64(-250, 250),
                rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
            };
            let dropped_unfsynced = match cell.keepers().crash_unfsynced(second_restart_keeper, crash_skew) {
                Ok(dropped) => dropped,
                Err(err)
                    if err.code == rtdb_log::errors::KEEPER_OPEN
                        && cell.keepers().has_injected_disk_faults(second_restart_keeper) =>
                {
                    // X-10: a misdirected write corrupted this single-zone replica; replace it fresh.
                    cell.keepers().stop(second_restart_keeper);
                    cell.keepers()
                        .start(second_restart_keeper, KeeperMedia::Fresh, crash_skew)
                        .unwrap();
                    0
                }
                Err(err) => panic!("seed {seed}: crash_unfsynced({second_restart_keeper:?}) failed: {err:?}"),
            };
            shrink::observe_bytes("reopened", dropped_unfsynced as u64, &second_restart_keeper.0.to_le_bytes());
            sometimes_hits.insert("unfsynced_keeper_crash_recovered".to_owned());
            if dropped_unfsynced > 0 {
                sometimes_hits.insert("unfsynced_wal_tail_dropped".to_owned());
            }
        }

        let mut phase3_tasks = tokio::task::JoinSet::new();
        for client_id in 0..CLIENTS {
            let ops = phase3_ops(&mask, client_id);
            if !ops.contains(&true) {
                continue;
            }
            let h = node2.clone();
            let cat = catalog2.clone();
            let eff = effects.clone();
            let cons = consultation.clone();
            let existing_keys = Arc::clone(&post_takeover_keys);
            phase3_tasks.spawn(async move {
                shrink::observe("phase3", client_id as u64, ());
                let mut local_writes = Vec::new();
                let mut local_reads = Vec::new();
                let mut local_unsettled = Vec::new();
                let mut last_ver = pre_kill_ver;
                let mut last_ts = pre_kill_ts;

                // Insert a new key and update an existing key to test bitemporal overwrite after takeover.
                let new_key = (client_id as i64) * 100 + 50;
                let [insert, update, read_docs, transfer] = ops;
                let mut inserted_new = false;
                if insert {
                    let new_val = format!("p3-s{seed}-c{client_id}-new");
                    let new_nonce = write_key(&format!("s{seed}-p3-c{client_id}-ins"), &eff);
                    let ins_sql = format!("INSERT INTO docs (_id, val) VALUES ({new_key}, '{new_val}')");
                    match execute_keyed_write(&h, &cat, &new_nonce, &ins_sql, &eff).await {
                        Ok((ver, ts)) => {
                            inserted_new = true;
                            last_ver = last_ver.max(ver);
                            last_ts = last_ts.max(ts);
                            local_writes.push(CommittedWrite {
                                client: client_id,
                                key: new_key,
                                value: new_val,
                                version: ver,
                                system_time: ts,
                            });
                        }
                        Err(err) => {
                            if err.effect() == OutcomeEffect::MayHaveApplied {
                                local_unsettled.push((client_id, new_key, new_val, new_nonce, ins_sql));
                            }
                        }
                    }
                }

                // Only UPDATE a row guaranteed to exist (a Phase-1 committed key, or `new_key` if
                // it just committed), avoiding 0-row no-op UPDATEs that return the snapshot cut
                // version without mutating any row.
                let p1_key = (client_id as i64) * 100 + 1;
                let target_upd_key = if existing_keys.contains(&p1_key) {
                    Some(p1_key)
                } else if inserted_new {
                    Some(new_key)
                } else {
                    None
                };
                if update {
                    shrink::observe("update", client_id as u64, target_upd_key);
                }
                if update && let Some(upd_key) = target_upd_key {
                    let upd_val = format!("p3-s{seed}-c{client_id}-upd");
                    let upd_nonce = write_key(&format!("s{seed}-p3-c{client_id}-upd"), &eff);
                    let upd_sql = format!("UPDATE docs SET val = '{upd_val}' WHERE _id = {upd_key}");
                    match execute_keyed_write(&h, &cat, &upd_nonce, &upd_sql, &eff).await {
                        Ok((ver, ts)) => {
                            last_ver = last_ver.max(ver);
                            last_ts = last_ts.max(ts);
                            local_writes.push(CommittedWrite {
                                client: client_id,
                                key: upd_key,
                                value: upd_val,
                                version: ver,
                                system_time: ts,
                            });
                        }
                        Err(err) => {
                            if err.effect() == OutcomeEffect::MayHaveApplied {
                                local_unsettled.push((client_id, upd_key, upd_val, upd_nonce, upd_sql));
                            }
                        }
                    }
                }

                if read_docs {
                    let read = linearizable_read_docs(
                        &h,
                        &cat,
                        &format!("p3-c{client_id}-r"),
                        last_ver,
                        last_ts,
                        &eff,
                        &cons,
                    )
                    .await;
                    local_reads.push(read);
                }
                if transfer {
                    // Multi-statement atomic transfer after failover on node-2.
                    let from = ((client_id as i64 + 1) % 3) + 1;
                    let to = ((client_id as i64 + 2) % 3) + 1;
                    let debit = format!("UPDATE acct SET bal = bal - 3 WHERE _id = {from}");
                    let credit = format!("UPDATE acct SET bal = bal + 3 WHERE _id = {to}");
                    let xfer_key = write_key(&format!("s{seed}-p3-c{client_id}-xfer"), &eff);
                    let _ = execute_keyed_ops(&h, &cat, &xfer_key, &[&debit, &credit], &eff).await;
                }
                (local_writes, local_reads, local_unsettled)
            });
        }

        log_phase("phase3 joining");
        while let Some(joined) = phase3_tasks.join_next().await {
            let (ws, rs, us) = joined.unwrap();
            for w in ws {
                oracle.record_write(w);
            }
            for r in rs {
                oracle.record_read(r);
            }
            for (c, k, v, n, s) in us {
                oracle.record_in_doubt(k, v.clone());
                unsettled.push((c, k, v, n, s));
            }
        }
        log_phase("phase4 quiesce + settle");

        // Phase 4: Quiesce all faults, settle any in-doubt client keys idempotently, and run strict oracle check.
        consultation.heal_all();
        consultation.set_dynamic_enabled(false);
        cell.keepers().set_disk_faults_enabled(false);
        rtdb_effects::buggify::set_enabled(false);
        // Let any keeper that crashed on a Phase-3 SimDisk fault finish its quiet_ms (1s) silence
        // window and re-establish quorum before quiescent Phase-4 settlement.
        effects.monotonic().sleep(Duration::from_secs(2)).await;

        if !unsettled.is_empty() {
            sometimes_hits.insert("in_doubt_write_settled".to_owned());
        }
        for (client_id, key, val, nonce, sql) in unsettled {
            shrink::observe_bytes("settle", client_id as u64, nonce.as_bytes());
            let (ver, ts) = execute_keyed_ops_with_attempts(&node2, &catalog2, &nonce, &[&sql], &effects, 48)
                .await
                .unwrap_or_else(|err| {
                    panic!("seed {seed}: quiescent Phase-4 settlement failed for key {key} ({sql}): {err:?}")
                });
            if !oracle.writes.iter().any(|w| w.version == ver) {
                oracle.record_write(CommittedWrite {
                    client: client_id,
                    key,
                    value: val,
                    version: ver,
                    system_time: ts,
                });
            }
        }

        let (max_ver, max_ts) = oracle.latest_committed();
        let final_read =
            linearizable_read_docs(&node2, &catalog2, "final-quiescent", max_ver, max_ts, &effects, &consultation)
                .await;
        oracle.verify_strict(seed, &final_read);

        // Quiescent reference checks: ordered-index agreement (`ReferenceAnswer`, no Lean clause), the history law over
        // the bitemporal history, and transfer conservation.
        {
            let (mut session, _att) = try_open_session(&node2, "simdb", &catalog2, &effects).await.unwrap();
            let mut idx_rows = Vec::new();
            let mut cursor = session
                .query_sql("SELECT _id, val FROM docs WHERE val >= '' ORDER BY val, _id", vec![])
                .await
                .unwrap();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for row in 0..rb.num_rows() {
                    let Value::I64(id) = read_value(rb.schema().field(0), rb.column(0).as_ref(), row).unwrap() else {
                        panic!("expected i64 _id");
                    };
                    let Value::Utf8(val) = read_value(rb.schema().field(1), rb.column(1).as_ref(), row).unwrap() else {
                        panic!("expected utf8 val");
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
            assert_eq!(
                idx_rows, expected_idx,
                "seed {seed}: ordered index disagrees with final quiescent base rows"
            );

            // Bitemporal history read back: versions tile per key and the open versions are the final quiescent read.
            let mut hist_cursor = session
                .query_sql(
                    "SELECT _id, val, _system_from, _system_to FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF TIMESTAMP '2200-01-01T00:00:00Z'",
                    vec![],
                )
                .await
                .unwrap();
            let mut versions: Vec<history_law::Version> = Vec::new();
            while let Some(batch) = hist_cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for row in 0..rb.num_rows() {
                    let Value::I64(id) = read_value(rb.schema().field(0), rb.column(0).as_ref(), row).unwrap() else {
                        panic!("expected i64 _id");
                    };
                    let Value::Utf8(val) = read_value(rb.schema().field(1), rb.column(1).as_ref(), row).unwrap() else {
                        panic!("expected utf8 val");
                    };
                    let Value::Timestamp { value: from, .. } = read_value(rb.schema().field(2), rb.column(2).as_ref(), row).unwrap() else {
                        panic!("expected timestamp _system_from");
                    };
                    let to = match read_value(rb.schema().field(3), rb.column(3).as_ref(), row).unwrap() {
                        Value::Null => None,
                        Value::Timestamp { value, .. } => Some(value),
                        other => panic!("expected nullable timestamp _system_to, got {other:?}"),
                    };
                    versions.push(history_law::Version { row: history_law::Row { id, val, n: 0 }, from, to });
                }
            }
            // `RTDB.System.Sim.HostHistory.versionsTile` and `currentIsOpen` over the history read back.
            let final_rows: Vec<history_law::Row> = final_read
                .rows
                .iter()
                .map(|(&id, val)| history_law::Row { id, val: val.clone(), n: 0 })
                .collect();
            if let Err(violation) =
                history_law::versions_tile(&versions).and_then(|()| history_law::current_is_open(&versions, &final_rows))
            {
                panic!("seed {seed}: FOR SYSTEM_TIME ALL: {violation}");
            }

            // `RTDB.System.Sim.HostHistory.conservedTransfers`: acct balances are conserved across failover.
            let mut bal_cursor = session.query_sql("SELECT bal FROM acct", vec![]).await.unwrap();
            let mut total_bal = 0i64;
            while let Some(batch) = bal_cursor.next_batch().await.unwrap() {
                let rb = batch.as_record_batch();
                for row in 0..rb.num_rows() {
                    let Value::I64(b) = read_value(rb.schema().field(0), rb.column(0).as_ref(), row).unwrap() else {
                        panic!("expected i64 bal");
                    };
                    total_bal += b;
                }
            }
            let balances = [history_law::Balance { label: "final-quiescent", cut: None, total: total_bal }];
            let law = history_law::History {
                attempts: &[],
                versions: &[],
                reads: Vec::new(),
                balances: balances.into(),
                opening_total: 300,
            };
            if let Err(violation) = law.conserved_transfers() {
                panic!("seed {seed}: {violation}");
            }
            sometimes_hits.insert("ordered_index_agreed".to_owned());
            sometimes_hits.insert("bitemporal_history_tiled".to_owned());
            sometimes_hits.insert("transfer_conserved".to_owned());
        }
        let final_rows = final_read.rows;
        log_phase("shutting down");

        // Clean shutdown of remaining processes.
        drop(att2);
        node2.shutdown();
        follower1.shutdown();
        worker1.shutdown();
        control.shutdown();
        log_phase("awaiting node2_task");
        node2_task.await.unwrap().unwrap();
        log_phase("awaiting follower1_task");
        follower1_task.await.unwrap().unwrap();
        log_phase("awaiting worker1_task");
        worker1_task.await.unwrap().unwrap();
        log_phase("awaiting control_task");
        control_task.await.unwrap().unwrap();
        log_phase("shutdown complete");

        let buggify = buggify_guard.finish();
        if buggify.total_fires() > 0 {
            sometimes_hits.insert("buggify_fired".to_owned());
        }
        (oracle.writes, oracle.reads, final_rows, sometimes_hits, buggify)
    });

    let trace = cell.trace();
    for entry in &trace {
        match entry.outcome {
            TraceOutcome::LoseAck => {
                sometimes_hits.insert("lose_ack_injected".to_owned());
            }
            TraceOutcome::Delay(d) if d >= Duration::from_millis(40) => {
                sometimes_hits.insert("gray_latency_injected".to_owned());
            }
            TraceOutcome::Sever if entry.kind == TraceKind::Stream => {
                sometimes_hits.insert("network_stream_severed".to_owned());
            }
            TraceOutcome::Fragment(_) if entry.kind == TraceKind::Stream => {
                sometimes_hits.insert("network_stream_fragmented".to_owned());
            }
            TraceOutcome::Refuse(_) if entry.domain == "blob" => {
                sometimes_hits.insert("blob_refusal_injected".to_owned());
            }
            TraceOutcome::Refuse(_) if entry.domain == "registers" => {
                sometimes_hits.insert("register_refusal_injected".to_owned());
            }
            TraceOutcome::Refuse(_) if entry.domain == "keeper" => {
                sometimes_hits.insert("keeper_refusal_injected".to_owned());
            }
            _ => {}
        }
    }

    let disk_stats = cell.keepers().disk_stats();
    if disk_stats.misdirected_reads + disk_stats.misdirected_writes > 0 {
        sometimes_hits.insert("simdisk_misdirected_io_injected".to_owned());
    }
    if disk_stats.write_faults + disk_stats.partial_write_faults + disk_stats.sync_faults > 0 {
        sometimes_hits.insert("simdisk_disk_fault_injected".to_owned());
    }
    if disk_stats.torn_writes_on_crash > 0
        || disk_stats.unsynced_writes_dropped > 0
        || disk_stats.reordered_writes_on_crash > 0
        || disk_stats.pending_dir_ops_dropped > 0
    {
        sometimes_hits.insert("simdisk_torn_tail_recovered".to_owned());
    }
    if disk_stats.unsynced_writes_dropped > 0 || disk_stats.torn_wal_submissions > 0 {
        sometimes_hits.insert("unfsynced_wal_tail_dropped".to_owned());
    }

    ChaosRunOutcome {
        writes,
        reads,
        final_rows,
        trace,
        sometimes_hits,
        buggify,
        disk_stats,
    }
}

fn configured_sim_seeds() -> Vec<u64> {
    if let Ok(single) = std::env::var("RTDB_SIM_SEED") {
        let seed: u64 = single
            .trim()
            .parse()
            .expect("RTDB_SIM_SEED must be an integer");
        return vec![seed];
    }
    let count: u64 = std::env::var("RTDB_SIM_SEEDS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(16);
    let first: u64 = std::env::var("RTDB_SIM_FIRST")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(1);
    let mut seeds: Vec<u64> = (first..first + count).collect();
    if let Ok(shard) = std::env::var("RTDB_SIM_SHARD") {
        let (idx_s, total_s) = shard
            .split_once('/')
            .expect("RTDB_SIM_SHARD must be formatted as '<idx>/<total>' (0-indexed)");
        let idx: usize = idx_s.trim().parse().expect("invalid shard index");
        let total: usize = total_s.trim().parse().expect("invalid shard total");
        assert!(total > 0 && idx < total, "invalid shard {idx}/{total}");
        seeds = seeds
            .into_iter()
            .enumerate()
            .filter_map(|(pos, seed)| (pos % total == idx).then_some(seed))
            .collect();
    }
    seeds
}

#[test]
fn sparse_cluster_mask_keeps_individual_operations_across_takeover() {
    let mask = shrink::Mask::Only(Arc::from([PHASE1 + 2, PHASE3 + 6]));
    let outcome = run_masked_cluster(7, rtdb_effects::deterministic::DEFAULT_EPOCH, true, mask);
    assert_eq!(outcome.final_rows.keys().copied().collect::<Vec<_>>(), [0, 2]);
    assert_eq!(outcome.reads.len(), 2);
}

#[test]
fn full_cluster_pinned_wave1_to_3_regression_seeds() {
    // Historical failing seeds from DST Waves 1–5 that uncovered real RTDB bugs.
    let epoch = rtdb_effects::deterministic::DEFAULT_EPOCH;
    for seed in [1u64, 2, 7, 9, 11, 12, 28, 40] {
        let outcome = run_full_cluster_chaos_seed(seed, epoch);
        assert!(
            outcome.writes.len() >= 2,
            "pinned seed {seed}: expected multiple committed writes, got {}",
            outcome.writes.len()
        );
    }
}

#[test]
fn full_cluster_multi_seed_chaos_dst_preserves_linearizability_and_bitemporal_monotonicity() {
    let epoch = rtdb_effects::deterministic::DEFAULT_EPOCH;
    let seeds = shrink::seeds(configured_sim_seeds);
    let pinned = std::env::var_os("RTDB_SIM_SEED").is_some();
    let workers = std::env::var("RTDB_SIM_THREADS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(4, std::num::NonZeroUsize::get)
                .min(4)
        })
        .clamp(1, seeds.len().max(1));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let sometimes_counts: std::sync::Mutex<BTreeMap<String, usize>> = std::sync::Mutex::new(BTreeMap::new());
    let disk_totals: std::sync::Mutex<rtdb_log::memory::SimDiskStats> =
        std::sync::Mutex::new(rtdb_log::memory::SimDiskStats::default());
    let buggify_sweep = BuggifySweepStats::new();
    let wall_start = std::time::Instant::now();
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let seeds_ref = &seeds;
            let next_ref = &next;
            let failed_ref = &failed;
            let sometimes_ref = &sometimes_counts;
            let disk_ref = &disk_totals;
            let buggify_ref = &buggify_sweep;
            handles.push(scope.spawn(move || {
                loop {
                    if failed_ref.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(&seed) = seeds_ref.get(idx) else { break };
                    let replay_env = if pinned { format!("RTDB_SIM_SEED={seed} ") } else { String::new() };
                    let outcome = shrink::run(seed, CLUSTER_STEPS, failed_ref, &replay_env, |mask| {
                        let expect_insert = (0..CLIENTS).any(|id| {
                            let [first, _, second, _, _] = phase1_ops(&mask, id);
                            first || second || phase3_ops(&mask, id)[0]
                        });
                        let outcome = seed::sweep(seed, pinned, false, || {
                            run_masked_cluster(seed, epoch, std::env::var_os("RTDB_SIM_CALM_DISK").is_none(), mask)
                        });
                        assert!(
                            !expect_insert || outcome.writes.len() >= 2,
                            "seed {seed}: expected multiple committed writes across phases, got {}",
                            outcome.writes.len()
                        );
                        assert!(
                            outcome.trace.iter().any(|e| e.process.as_str() == "node-1"),
                            "seed {seed}: expected traced calls from node-1"
                        );
                        assert!(
                            outcome.trace.iter().any(|e| e.process.as_str() == "node-2"),
                            "seed {seed}: expected traced calls from node-2"
                        );
                        assert!(
                            outcome.trace.iter().any(|e| e.process.as_str() == "follower-1"),
                            "seed {seed}: expected traced calls from follower-1"
                        );
                        assert!(
                            outcome.trace.iter().any(|e| e.process.as_str() == "worker-1"),
                            "seed {seed}: expected traced calls from worker-1"
                        );
                        outcome
                    });
                    buggify_ref.merge(&outcome.buggify);
                    disk_ref.lock().unwrap().add(&outcome.disk_stats);
                    let mut guard = sometimes_ref.lock().unwrap();
                    for gate in outcome.sometimes_hits {
                        *guard.entry(gate).or_insert(0) += 1;
                    }
                }
            }));
        }
        let mut first_panic = None;
        for handle in handles {
            if let Err(payload) = handle.join() {
                failed.store(true, std::sync::atomic::Ordering::Release);
                if first_panic.is_none() {
                    first_panic = Some(payload);
                }
            }
        }
        if let Some(payload) = first_panic {
            std::panic::resume_unwind(payload);
        }
    });

    let elapsed_secs = wall_start.elapsed().as_secs_f64();
    let seeds_per_sec = seeds.len() as f64 / elapsed_secs.max(1e-6);
    let sometimes_map = sometimes_counts.into_inner().unwrap();
    let disk_stats = disk_totals.into_inner().unwrap();
    let buggify_snap = buggify_sweep.stats().sites;
    let buggify_total_fires = buggify_sweep.stats().total_fires();
    eprintln!(
        "sim: swept {} seeds across {workers} workers in {elapsed_secs:.2}s ({seeds_per_sec:.2} seeds/s), buggify_compiled={} fires={buggify_total_fires}, simdisk={disk_stats:?}, sometimes={sometimes_map:?}",
        seeds.len(),
        rtdb_effects::buggify::is_compiled(),
    );
    if rtdb_effects::buggify::is_compiled() && !buggify_snap.is_empty() {
        eprintln!("sim BUGGIFY stats:\n{}", buggify_sweep.stats().summary());
    }

    const REQUIRED: &[&str] = &[
        "failover_completed",
        "wall_ahead_keeper_excluded",
        "unfsynced_keeper_crash_recovered",
        "unfsynced_wal_tail_dropped",
        "in_doubt_write_settled",
        "runtime_partition_healed",
        "lose_ack_injected",
        "gray_latency_injected",
        "network_stream_severed",
        "network_stream_fragmented",
        "blob_refusal_injected",
        "register_refusal_injected",
        "keeper_refusal_injected",
        "simdisk_disk_fault_injected",
        "simdisk_misdirected_io_injected",
        "simdisk_bitflip_rejected",
        "local_cache_io_faults_recovered",
        "simdisk_torn_tail_recovered",
        "ordered_index_agreed",
        "bitemporal_history_tiled",
        "transfer_conserved",
    ];

    if let Ok(path) = std::env::var("RTDB_SIM_RECEIPT_PATH") {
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
            "suite": "sim",
            "seeds": seeds,
            "seed_count": seeds.len(),
            "elapsed_secs": elapsed_secs,
            "seeds_per_sec": seeds_per_sec,
            "sometimes_hits": sometimes_map,
            "coverage_min_seeds": 8,
            "required_gates": REQUIRED,
            "simdisk_stats": {
                "writes": disk_stats.writes,
                "syncs": disk_stats.syncs,
                "crashes": disk_stats.crashes,
                "read_faults": disk_stats.read_faults,
                "misdirected_reads": disk_stats.misdirected_reads,
                "misdirected_writes": disk_stats.misdirected_writes,
                "write_faults": disk_stats.write_faults,
                "partial_write_faults": disk_stats.partial_write_faults,
                "sync_faults": disk_stats.sync_faults,
                "unsynced_writes_dropped": disk_stats.unsynced_writes_dropped,
                "torn_writes_on_crash": disk_stats.torn_writes_on_crash,
                "torn_wal_submissions": disk_stats.torn_wal_submissions,
                "sector_tears_on_crash": disk_stats.sector_tears_on_crash,
                "reordered_writes_on_crash": disk_stats.reordered_writes_on_crash,
                "pending_dir_ops_dropped": disk_stats.pending_dir_ops_dropped,
                "gray_slow_ios": disk_stats.gray_slow_ios,
            },
            "buggify_compiled": rtdb_effects::buggify::is_compiled(),
            "buggify_fires": buggify_total_fires,
            "buggify_sites": buggify_sites,
            "failures": [],
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).unwrap())
            .unwrap_or_else(|e| panic!("failed to write sim receipt to {path}: {e}"));
        // The fleet checks the union of shard hits against the full suite's gates.
        if std::env::var_os("RTDB_DST_FLEET_SHARD").is_some() {
            return;
        }
    }

    let allow_short = std::env::var("RTDB_DST_ALLOW_SHORT_RUN").as_deref() == Ok("1");
    if shrink::require_coverage(seeds.len(), allow_short) {
        for &required in REQUIRED {
            assert!(
                sometimes_map.get(required).copied().unwrap_or(0) > 0,
                "sim Sometimes coverage gate never hit across {} seeds: {required} (observed: {sometimes_map:?})",
                seeds.len()
            );
        }
        if rtdb_effects::buggify::is_compiled() {
            assert!(
                sometimes_map.get("buggify_fired").copied().unwrap_or(0) > 0,
                "sim BUGGIFY was compiled in but never fired across {} seeds!",
                seeds.len()
            );
        }
    }
}

#[test]
fn sim_storage_corrupt_object_bytes_fail_closed() {
    // Negative control: corrupting sealed object bytes returned by `blob::read` / `blob::get_tagged`
    // MUST cause RTDB reads to fail closed (never silently returning corrupted rows), and healing
    // the storage corruption restores clean reads.
    let seed = 901u64;
    let epoch = rtdb_effects::deterministic::DEFAULT_EPOCH;
    let cell = CellMedia::with_epoch_and_clock_bounds(
        Seed(seed),
        epoch,
        sim_clock_bounds(),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = cell.effects();
    let consultation = cell.consultation();
    let cache_n1 = tempfile::tempdir().unwrap();
    let cache_n2 = tempfile::tempdir().unwrap();

    cell.block_on(async {
        let (control, control_driver) = assemble(
            sim_control_spec(seed),
            cell.control_providers(ProcessIdentity::new("control")).await.unwrap(),
        )
        .await
        .unwrap();
        let control_task = tokio::spawn(control_driver.run());
        effects.monotonic().sleep(Duration::from_secs(2)).await;

        let (node1, node1_driver) = assemble_with_retry(
            || sim_node_spec(&cell, cache_n1.path().to_owned(), "zone-a"),
            || cell.providers(ProcessIdentity::new("node-1"), "pool-a"),
            &effects,
            "corrupt-n1",
        )
        .await;
        let node1_task = tokio::spawn(node1_driver.run());

        let (node2, node2_driver) = assemble_with_retry(
            || sim_node_spec(&cell, cache_n2.path().to_owned(), "zone-b"),
            || cell.providers(ProcessIdentity::new("node-2"), "pool-a"),
            &effects,
            "corrupt-n2",
        )
        .await;
        let node2_task = tokio::spawn(node2_driver.run());

        node1.lifecycle().serving().await.unwrap();
        node2.lifecycle().serving().await.unwrap();
        control.lifecycle().serving().await.unwrap();

        let att1 = attach_with_retry(&node1, "simdb", "corrupt-n1", &effects, &consultation).await;
        let cat1 = att1.catalog().to_owned();
        // Write enough rows to seal durable objects, then kill node-1 so node-2 must read cold from object storage.
        for i in 1..=6i64 {
            let sql = format!("INSERT INTO docs (_id, val) VALUES ({i}, 'durable-row-{i}')");
            execute_keyed_write(&node1, &cat1, &write_key(&format!("c-{i}"), &effects), &sql, &effects)
                .await
                .unwrap();
        }
        drop(att1);
        let mut life = node1.lifecycle();
        node1.kill();
        assert_eq!(life.stopped().await, HostExit::Killed);
        node1_task.await.unwrap().unwrap();

        effects.monotonic().sleep(Duration::from_secs(10)).await;
        let att2 = attach_with_retry(&node2, "simdb", "corrupt-n2", &effects, &consultation).await;
        let cat2 = att2.catalog().to_owned();
        // Inject `CallFault::CorruptBytes` on every `blob::read` and `blob::get_tagged` from node-2
        // targeting unit objects (`~objects/` or `units/`).
        let corrupt_read = SiteFilter::for_domain("blob")
            .with_process(ProcessIdentity::new("node-2"))
            .with_operation("read");
        let corrupt_tagged = SiteFilter::for_domain("blob")
            .with_process(ProcessIdentity::new("node-2"))
            .with_operation("get_tagged");
        consultation.partition_call(corrupt_read.clone(), CallFault::CorruptBytes);
        consultation.partition_call(corrupt_tagged.clone(), CallFault::CorruptBytes);

        // Attempt a direct read through node-2: either the cold object read fails closed with an
        // error, OR if rows were still served solely from WAL replay in memory, verify that corrupting
        // blob::get_tagged/read on a fresh direct `BlobStore` / catalog read fails closed and NEVER
        // yields corrupted row data!
        let (mut session, _att) = try_open_session(&node2, "simdb", &cat2, &effects).await.unwrap();
        let query_res = async {
            let mut cursor = session
                .query_sql("SELECT _id, val FROM docs ORDER BY _id", vec![])
                .await?;
            let mut rows = BTreeMap::new();
            while let Some(batch) = cursor.next_batch().await? {
                let rb = batch.as_record_batch();
                for r in 0..rb.num_rows() {
                    let Value::I64(id) = read_value(rb.schema().field(0), rb.column(0).as_ref(), r).unwrap() else {
                        panic!("expected i64");
                    };
                    let Value::Utf8(val) = read_value(rb.schema().field(1), rb.column(1).as_ref(), r).unwrap() else {
                        panic!("expected utf8");
                    };
                    rows.insert(id, val);
                }
            }
            Ok::<_, Anomaly>(rows)
        }
        .await;
        match query_res {
            Err(_) => {
                // Failed closed as expected when reading corrupted persisted unit/catalog objects!
            }
            Ok(rows) => {
                // If served from in-memory WAL tail, every single row MUST still equal exact uncorrupted values!
                assert_eq!(rows.len(), 6);
                for i in 1..=6i64 {
                    assert_eq!(rows.get(&i).map(String::as_str), Some(format!("durable-row-{i}").as_str()));
                }
            }
        }
        // Also force a cold attach on a brand-new node-3 while blob::read/get_tagged is corrupted:
        // opening any sealed catalog/root/unit object MUST fail closed (never silently decode garbage!).
        let cache_n3 = tempfile::tempdir().unwrap();
        let (node3, node3_driver) = assemble_with_retry(
            || sim_node_spec(&cell, cache_n3.path().to_owned(), "zone-c"),
            || cell.providers(ProcessIdentity::new("node-3"), "pool-a"),
            &effects,
            "corrupt-n3",
        )
        .await;
        let node3_task = tokio::spawn(node3_driver.run());
        node3.lifecycle().serving().await.unwrap();

        let corrupt_n3_read = SiteFilter::for_domain("blob")
            .with_process(ProcessIdentity::new("node-3"))
            .with_operation("read");
        let corrupt_n3_tagged = SiteFilter::for_domain("blob")
            .with_process(ProcessIdentity::new("node-3"))
            .with_operation("get_tagged");
        consultation.partition_call(corrupt_n3_read.clone(), CallFault::CorruptBytes);
        consultation.partition_call(corrupt_n3_tagged.clone(), CallFault::CorruptBytes);
        assert!(
            node3.attach("simdb").await.is_err(),
            "attaching node-3 over bit-flipped storage objects must fail closed!"
        );
        assert!(
            consultation
                .trace()
                .iter()
                .any(|e| e.outcome == TraceOutcome::CorruptBytes),
            "expected TraceOutcome::CorruptBytes in simulation trace"
        );

        // Heal corruption and confirm clean recovery & exact row integrity!
        consultation.heal_all();
        let recovered = linearizable_read_docs(&node2, &cat2, "post-corrupt-heal", 0, Timestamp::MIN, &effects, &consultation).await;
        assert_eq!(recovered.rows.len(), 6);
        for i in 1..=6i64 {
            assert_eq!(recovered.rows.get(&i).map(String::as_str), Some(format!("durable-row-{i}").as_str()));
        }

        drop(att2);
        node3.shutdown();
        node2.shutdown();
        control.shutdown();
        node3_task.await.unwrap().unwrap();
        node2_task.await.unwrap().unwrap();
        control_task.await.unwrap().unwrap();
    });
}

#[test]
fn seeded_dynamic_faults_over_cell_media_replay_identical_trace_and_shrink() {
    use logkeeper_contract::{ClusterId, GroupId, HeadVersion, Key32, LogId, LogRef, OwnerGroup, ScopeId, SegmentId};

    let refused = Anomaly::from_code(
        Code::new(
            "rtdb.sim/replay-refused",
            Kind::Unavailable(UnavailableKind::Unavailable),
        ),
        "injected dynamic refusal",
    );
    let make_plan = || {
        FaultPlan::empty()
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("blob"))
                    .with_refuse(250_000, refused.clone())
                    .with_lose_ack(250_000)
                    .with_delay(200_000, Duration::from_millis(1), Duration::from_millis(5)),
            )
            .with_call_policy(
                CallPolicy::new(SiteFilter::for_domain("segment-keys"))
                    .with_refuse(300_000, refused.clone())
                    .with_lose_ack(200_000),
            )
    };

    let run_scenario = |seed: Seed, plan: FaultPlan, runtime_partition: bool| -> (Vec<TraceEntry>, Option<&'static str>) {
        let cell = CellMedia::new(seed, plan).unwrap();
        let consultation = cell.consultation();
        let failure = cell.block_on(async {
            let Providers::Node(node) = cell
                .providers(ProcessIdentity::new("node-1"), "pool-a")
                .await
                .unwrap()
            else {
                panic!("expected node providers");
            };
            let Providers::Follower(follower) = cell
                .follower_providers(ProcessIdentity::new("follower-1"), "pool-a")
                .await
                .unwrap()
            else {
                panic!("expected follower providers");
            };
            let registers = RegisterStore::new(node.registers.clone());
            let log = LogRef {
                cluster: ClusterId::new(MEMORY_CELL).unwrap(),
                owner: GroupId::new(ScopeId::new("memory").unwrap(), OwnerGroup::new("pool-a").unwrap()),
                log: LogId(11),
            };
            let key = Key32::new([0x33; 32]);

            let mut saw_blob_err = false;
            let mut saw_seg_err = false;
            for i in 0..12u64 {
                if runtime_partition && i == 4 {
                    consultation.partition_call(
                        SiteFilter::for_domain("blob").with_process(ProcessIdentity::new("node-1")),
                        CallFault::LoseAck,
                    );
                }
                if runtime_partition && i == 6 {
                    consultation.heal_all();
                }
                if registers
                    .create(&format!("sim/replay/{i}"), Bytes::from(format!("v{i}")))
                    .await
                    .is_err()
                {
                    saw_blob_err = true;
                }
                if follower
                    .segment_keys
                    .create(&log, SegmentId(u128::from(i + 1)), HeadVersion(1), &key)
                    .await
                    .is_err()
                {
                    saw_seg_err = true;
                }
            }
            (saw_blob_err && saw_seg_err).then_some("dual-port-fault")
        });
        (cell.trace(), failure)
    };

    // Identical seed + dynamic policy reproduces bit-for-bit identical port-boundary trace.
    let (trace_a, fail_a) = run_scenario(Seed(77), make_plan(), true);
    let (trace_b, fail_b) = run_scenario(Seed(77), make_plan(), true);
    assert_eq!(fail_a, Some("dual-port-fault"));
    assert_eq!(fail_a, fail_b);
    assert_eq!(trace_a, trace_b);

    // Converting the dynamic run's injected faults (including runtime partition verdicts) into a static FaultPlan
    // reproduces the failure without runtime hooks and shrinks to the exact 2-fault minimal reproducer via replay::reduce.
    let injected: Vec<TraceEntry> = trace_a
        .into_iter()
        .filter(|e| e.outcome != TraceOutcome::Proceed)
        .collect();
    assert!(injected.len() >= 2);
    let reduced = replay::reduce(injected, &"dual-port-fault", |subset| {
        let plan = FaultPlan::from_trace(subset, |_| refused.clone());
        Ok::<_, std::convert::Infallible>(run_scenario(Seed(77), plan, false).1)
    })
    .unwrap();
    assert_eq!(reduced.len(), 2, "expected minimal 2-fault reproducer, got {reduced:#?}");
    assert!(reduced.iter().any(|e| e.domain == "blob"));
    assert!(reduced.iter().any(|e| e.domain == "segment-keys"));
}

#[test]
fn simulated_tls_slots_reuse_keys_and_certificates_only_with_matching_subject_and_time() {
    let identity = |seed, pool: &str, epoch| {
        let cell = CellMedia::with_epoch(Seed(seed), epoch, FaultPlan::empty()).unwrap();
        cell.block_on(async {
            let Providers::Node(first) = cell.providers(ProcessIdentity::new("first"), pool).await.unwrap() else {
                panic!("expected node providers");
            };
            let Providers::Node(second) = cell.providers(ProcessIdentity::new("second"), pool).await.unwrap() else {
                panic!("expected node providers");
            };
            assert_ne!(first.identity.node(), second.identity.node());
            assert_ne!(first.identity.key_digest(), second.identity.key_digest());
            first.identity
        })
    };
    let epoch = WallTime::from_secs(1_700_000_000).unwrap();
    let first = identity(7, "tls-a", epoch);
    let next = identity(8, "tls-a", epoch);
    assert!(std::ptr::eq(first.key().spki().as_ptr(), next.key().spki().as_ptr()));
    assert_eq!(first.certificate(), next.certificate());
    let other = identity(7, "tls-b", epoch);
    assert_eq!(other.scope().pool(), "tls-b");
    assert_ne!(first.certificate(), other.certificate());
    let later = identity(7, "tls-a", epoch.checked_add(Duration::from_secs(3601)).unwrap());
    assert!(later.not_before() > first.not_after());
    assert_eq!(identity(7, "tls-a", epoch).certificate(), first.certificate());
}

#[test]
fn full_cluster_chaos_seed_replays_bit_for_bit_identically() {
    let epoch = rtdb_effects::deterministic::DEFAULT_EPOCH;
    let first = run_masked_cluster(7, epoch, true, shrink::Mask::All);
    let second = run_masked_cluster(7, epoch, true, shrink::Mask::All);
    assert!(first.sometimes_hits.contains("simdisk_bitflip_rejected"));
    assert_eq!(first.final_rows.get(&0).map(String::as_str), Some("boot-7"));
    assert!(!first.writes.is_empty());
    assert!(!first.reads.is_empty());
    assert!(first.trace.iter().any(|e| e.outcome != TraceOutcome::Proceed));
    let first_divergence = first
        .trace
        .iter()
        .zip(second.trace.iter())
        .enumerate()
        .find(|(_, (a, b))| a != b);
    let context = first_divergence.map(|(idx, _)| {
        let start = idx.saturating_sub(6);
        first.trace[start..idx].to_vec()
    });
    assert!(
        first_divergence.is_none() && first.trace.len() == second.trace.len(),
        "RAW port-boundary trace diverged across repeated runs of seed 7 (len {} vs {}): first diff = {first_divergence:#?}\npreceding entries = {context:#?}",
        first.trace.len(),
        second.trace.len(),
    );
    assert_eq!(
        first.final_rows, second.final_rows,
        "final rows diverged across repeated runs of seed 7"
    );
    assert_eq!(
        first.writes, second.writes,
        "committed writes (versions/timestamps/order) diverged across repeated runs of seed 7"
    );
    assert_eq!(
        first.reads, second.reads,
        "observed linearizable reads diverged across repeated runs of seed 7"
    );
    assert_eq!(
        first.buggify, second.buggify,
        "BUGGIFY firing telemetry diverged across repeated runs of seed 7"
    );
    assert_eq!(
        first.sometimes_hits, second.sometimes_hits,
        "Sometimes coverage hits diverged across repeated runs of seed 7"
    );
    assert_eq!(first.disk_stats, second.disk_stats, "SimDisk stats diverged across repeated runs of seed 7");
}

#[test]
fn full_cluster_boundary_cut_fault_and_double_failover_dst() {
    let epoch = rtdb_effects::deterministic::DEFAULT_EPOCH;
    for seed in [41u64, 42u64] {
        let mut rng = SimRng::new(Seed(seed));
        let plan = build_chaos_plan(seed, &mut rng);
        let cell = CellMedia::with_epoch_and_clock_bounds(Seed(seed), epoch, sim_clock_bounds(), plan).unwrap();
        let effects = cell.effects();
        let consultation = cell.consultation();
        consultation.set_dynamic_enabled(false);

        let cache_n1 = tempfile::tempdir().unwrap();
        let cache_n2 = tempfile::tempdir().unwrap();
        let cache_n3 = tempfile::tempdir().unwrap();
        let cache_f1 = tempfile::tempdir().unwrap();

        cell.block_on(async {
            let (control, control_driver) = assemble(
                sim_control_spec(seed),
                cell.control_providers(ProcessIdentity::new("control")).await.unwrap(),
            )
            .await
            .unwrap();
            let control_task = tokio::spawn(control_driver.run());
            effects.monotonic().sleep(Duration::from_secs(2)).await;

            let (node1, node1_driver) = assemble_with_retry(
                || sim_node_spec(&cell, cache_n1.path().to_owned(), "zone-a"),
                || cell.providers(ProcessIdentity::new("node-1"), "pool-a"),
                &effects,
                "df-node-1",
            )
            .await;
            let node1_task = tokio::spawn(node1_driver.run());

            let (node2, node2_driver) = assemble_with_retry(
                || sim_node_spec(&cell, cache_n2.path().to_owned(), "zone-b"),
                || cell.providers(ProcessIdentity::new("node-2"), "pool-a"),
                &effects,
                "df-node-2",
            )
            .await;
            let node2_task = tokio::spawn(node2_driver.run());

            let (follower1, follower1_driver) = assemble(
                sim_follower_spec(&cell, cache_f1.path().to_owned(), "zone-c"),
                cell.follower_providers(ProcessIdentity::new("follower-1"), "pool-a").await.unwrap(),
            )
            .await
            .unwrap();
            let follower1_task = tokio::spawn(follower1_driver.run());

            node1.lifecycle().serving().await.unwrap();
            node2.lifecycle().serving().await.unwrap();
            follower1.lifecycle().serving().await.unwrap();
            control.lifecycle().serving().await.unwrap();

            let att1 = attach_with_retry(&node1, "simdb", "df-node1", &effects, &consultation).await;
            let cat1 = att1.catalog().to_owned();
            let mut oracle = LinearizabilityOracle::default();

            let (v0, t0) = execute_keyed_write(
                &node1,
                &cat1,
                &write_key(&format!("df-{seed}-k1"), &effects),
                &format!("INSERT INTO docs (_id, val) VALUES (1, 'n1-{seed}')"),
                &effects,
            )
            .await
            .unwrap();
            oracle.record_write(CommittedWrite {
                client: 0,
                key: 1,
                value: format!("n1-{seed}"),
                version: v0,
                system_time: t0,
            });

            // Failover 1: kill node-1 while injecting blob create faults against node-2 so boundary-root completion
            // faces real storage faults while node-2 serves concurrent writes.
            drop(att1);
            let mut n1_life = node1.lifecycle();
            node1.kill();
            assert_eq!(n1_life.stopped().await, HostExit::Killed);
            node1_task.await.unwrap().unwrap();

            consultation.set_dynamic_enabled(true);
            let blob_fault = SiteFilter::for_domain("blob")
                .with_process(ProcessIdentity::new("node-2"))
                .with_operation("put");
            consultation.partition_call(
                blob_fault.clone(),
                CallFault::Refuse(Anomaly::from_code(
                    Code::new("rtdb.sim/boundary-blob-fault", Kind::Unavailable(UnavailableKind::Unavailable)),
                    "transient blob fault during boundary completion",
                )),
            );

            effects.monotonic().sleep(Duration::from_secs(10)).await;

            let att2 = attach_with_retry(&node2, "simdb", "df-node2", &effects, &consultation).await;
            let cat2 = att2.catalog().to_owned();

            // Write on node-2 while boundary-root upload is faulted, then heal blob faults so node-2 can complete its cut.
            let (v1, t1) = execute_keyed_write(
                &node2,
                &cat2,
                &write_key(&format!("df-{seed}-k2"), &effects),
                &format!("INSERT INTO docs (_id, val) VALUES (2, 'n2-during-fault-{seed}')"),
                &effects,
            )
            .await
            .unwrap();
            oracle.record_write(CommittedWrite {
                client: 1,
                key: 2,
                value: format!("n2-during-fault-{seed}"),
                version: v1,
                system_time: t1,
            });
            consultation.heal_call(&blob_fault);
            let (v2, t2) = execute_keyed_write(
                &node2,
                &cat2,
                &write_key(&format!("df-{seed}-k3"), &effects),
                &format!("UPDATE docs SET val = 'n2-after-heal-{seed}' WHERE _id = 1"),
                &effects,
            )
            .await
            .unwrap();
            oracle.record_write(CommittedWrite {
                client: 1,
                key: 1,
                value: format!("n2-after-heal-{seed}"),
                version: v2,
                system_time: t2,
            });

            // Bring up standby node-3 cleanly before killing node-2 so Failover 1 deterministically lands on node-2
            // (under node-2's injected blob faults) and Failover 2 deterministically lands on node-3.
            consultation.heal_all();
            consultation.set_dynamic_enabled(false);
            let (node3, node3_driver) = assemble_with_retry(
                || sim_node_spec(&cell, cache_n3.path().to_owned(), "zone-c"),
                || cell.providers(ProcessIdentity::new("node-3"), "pool-a"),
                &effects,
                "df-node-3",
            )
            .await;
            let node3_task = tokio::spawn(node3_driver.run());
            node3.lifecycle().serving().await.unwrap();

            // Failover 2: kill node-2 and verify node-3 replays the entire chain cleanly.
            drop(att2);
            let mut n2_life = node2.lifecycle();
            node2.kill();
            assert_eq!(n2_life.stopped().await, HostExit::Killed);
            node2_task.await.unwrap().unwrap();

            consultation.heal_all();
            consultation.set_dynamic_enabled(false);
            effects.monotonic().sleep(Duration::from_secs(10)).await;

            let att3 = attach_with_retry(&node3, "simdb", "df-node3", &effects, &consultation).await;
            let cat3 = att3.catalog().to_owned();
            let (v3, t3) = execute_keyed_write(
                &node3,
                &cat3,
                &write_key(&format!("df-{seed}-k4"), &effects),
                &format!("INSERT INTO docs (_id, val) VALUES (3, 'n3-{seed}')"),
                &effects,
            )
            .await
            .unwrap();
            oracle.record_write(CommittedWrite {
                client: 2,
                key: 3,
                value: format!("n3-{seed}"),
                version: v3,
                system_time: t3,
            });

            let (max_ver, max_ts) = oracle.latest_committed();
            let final_read =
                linearizable_read_docs(&node3, &cat3, "df-final", max_ver, max_ts, &effects, &consultation).await;
            oracle.verify_strict(seed, &final_read);
            assert_eq!(final_read.rows.get(&1).map(String::as_str), Some(format!("n2-after-heal-{seed}").as_str()));
            assert_eq!(final_read.rows.get(&2).map(String::as_str), Some(format!("n2-during-fault-{seed}").as_str()));
            assert_eq!(final_read.rows.get(&3).map(String::as_str), Some(format!("n3-{seed}").as_str()));

            drop(att3);
            node3.shutdown();
            follower1.shutdown();
            control.shutdown();
            node3_task.await.unwrap().unwrap();
            follower1_task.await.unwrap().unwrap();
            control_task.await.unwrap().unwrap();
        });
    }
}
