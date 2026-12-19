
#![recursion_limit = "256"]

//! Deterministic whole-system simulation scenarios over [`support::CellMedia`] and
//! [`rtdb_host::assemble::assemble`] (Pass O §3.2, N8, N9, N10, X9).
//!
//! Every scenario runs on `DeterministicEffects` with `CellMedia`'s exhaustively decorated
//! `Providers`; fault-free scenarios pass `FaultPlan::empty()`, and fixed fault cases assert both
//! the fault's observable outcome and its replay trace entry.

mod support;

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use rtdb_auth::{AuthConfig, Secret};
use rtdb_columnar::read_value;
use rtdb_effects::{
    Skew, Skewed, WallClock, WallTime,
    deterministic::{
        CallFault, CallPolicy, CallRule, DeterministicEffects, FaultPlan, Occurrence,
        ProcessIdentity, Seed, SiteFilter, StreamPolicy, TraceEntry, TraceOutcome,
        replay,
    },
};
use rtdb_host::{
    assemble::assemble,
    driver::HostExit,
    handle::HostHandle,
    memory::MEMORY_CELL,
    providers::Providers,
    spec::{ControlSections, FollowerSections, NodeSections, ProcessSpec, Role, WorkerSections},
};
use rtdb_log::memory::KeeperMedia;
use rtdb_session::{
    session::{AccessSettings, ReadWriteSettings, TransactionSettings},
    txn::ClientKey,
};
use rtdb_store::register::{Db, Pool, RegisterStore};
use rtdb_tx::TxOp;
use rtdb_value::{
    error::{Anomaly, Code, Kind, OutcomeEffect, UnavailableKind},
    timestamp::Timestamp,
    value::Value,
};
use support::CellMedia;

fn minimal_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf) -> ProcessSpec {
    let mut configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("compactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    )
    .unwrap();
    configuration.pgwire = None;
    configuration.grpc = None;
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
    let cell = CellMedia::with_epoch(Seed(101), sim_epoch(), FaultPlan::empty()).unwrap();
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
    use logkeeper_contract::{CellId, DbId, DbRef, DomainId, HeadVersion, Key32, PoolId, PoolName, SegmentId};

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
        let db = DbRef {
            cell: CellId::new(MEMORY_CELL).unwrap(),
            pool: PoolId::new(DomainId::new("memory").unwrap(), PoolName::new("pool-a").unwrap()),
            db: DbId(7),
        };
        let key = Key32::new([0xAB; 32]);
        assert!(follower.segment_keys.create(&db, SegmentId(1), HeadVersion(1), &key).await.is_err());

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

    fn verify_strict(&self, seed: u64, final_read: &ObservedRead) {
        assert!(
            !self.writes.is_empty(),
            "seed {seed}: simulation produced no committed writes"
        );

        // 1. Strict bitemporal monotonicity across every observed write receipt.
        let mut sorted = self.writes.clone();
        sorted.sort_by_key(|w| w.version);
        for pair in sorted.windows(2) {
            let prev = &pair[0];
            let next = &pair[1];
            assert!(
                prev.version < next.version,
                "seed {seed}: duplicate or regressed write version: {prev:?} vs {next:?}"
            );
            assert!(
                prev.system_time < next.system_time,
                "seed {seed}: non-monotonic system_time: v{} ({:?}) -> v{} ({:?})",
                prev.version,
                prev.system_time,
                next.version,
                next.system_time
            );
        }

        // 2. Every linearizable read must observe at least its causal floor and all committed writes <= cut_version.
        let mut all_reads: Vec<&ObservedRead> = self.reads.iter().collect();
        all_reads.push(final_read);
        for read in all_reads {
            assert!(
                read.cut_version >= read.min_known_version,
                "seed {seed}: linearizable read '{}' regressed version: cut={} < known={}",
                read.reader,
                read.cut_version,
                read.min_known_version
            );
            assert!(
                read.cut_system_time >= read.min_known_time,
                "seed {seed}: linearizable read '{}' regressed system_time: cut={:?} < known={:?}",
                read.reader,
                read.cut_system_time,
                read.min_known_time
            );

            // Reconstruct exact committed state at `read.cut_version`.
            let mut expected = BTreeMap::<i64, String>::new();
            for w in &sorted {
                if w.version <= read.cut_version {
                    expected.insert(w.key, w.value.clone());
                }
            }
            for (k, expected_val) in &expected {
                let observed = read.rows.get(k);
                let allowed_in_doubt = self
                    .in_doubt_values
                    .get(k)
                    .is_some_and(|vals| observed.is_some_and(|v| vals.contains(v)));
                assert!(
                    observed == Some(expected_val) || allowed_in_doubt,
                    "seed {seed}: read '{}' at v{} missing/mismatched key {k}: expected={expected_val:?}, observed={observed:?}",
                    read.reader,
                    read.cut_version
                );
            }
            for (k, obs_val) in &read.rows {
                let matches_expected = expected.get(k) == Some(obs_val);
                let matches_in_doubt = self
                    .in_doubt_values
                    .get(k)
                    .is_some_and(|vals| vals.contains(obs_val));
                assert!(
                    matches_expected || matches_in_doubt,
                    "seed {seed}: read '{}' at v{} observed phantom value ({k} -> {obs_val:?})",
                    read.reader,
                    read.cut_version
                );
            }
        }

        // 3. Final quiescent read must be >= highest committed version and contain every committed write.
        let (max_ver, max_ts) = self.latest_committed();
        assert!(
            final_read.cut_version >= max_ver,
            "seed {seed}: final read cut {} < max committed version {}",
            final_read.cut_version,
            max_ver
        );
        assert!(
            final_read.cut_system_time >= max_ts,
            "seed {seed}: final read time {:?} < max committed time {:?}",
            final_read.cut_system_time,
            max_ts
        );
        let mut expected_final = BTreeMap::<i64, String>::new();
        for w in &sorted {
            expected_final.insert(w.key, w.value.clone());
        }
        for (k, expected_val) in &expected_final {
            let observed = final_read.rows.get(k);
            assert_eq!(
                observed,
                Some(expected_val),
                "seed {seed}: final quiescent read lost/diverged key {k}"
            );
        }
    }
}

fn sim_auth() -> AuthConfig {
    AuthConfig::SingleRootUser {
        password: Secret::new("secret"),
    }
}

fn sim_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf, zone: &str) -> ProcessSpec {
    let mut configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("compactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    )
    .unwrap();
    configuration.pgwire = None;
    configuration.grpc = None;
    configuration.auth = sim_auth();
    let allocation_limit_bytes = 256 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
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
    let mut configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("compactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    )
    .unwrap();
    configuration.pgwire = None;
    configuration.grpc = None;
    configuration.auth = sim_auth();
    let allocation_limit_bytes = 256 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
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
    let mut configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("compactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    )
    .unwrap();
    configuration.pgwire = None;
    configuration.grpc = None;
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
    // Under DeterministicEffects (`start_paused(true)`), virtual time can jump tens to hundreds of
    // seconds per real millisecond while Logkeeper's X-7 local clock validator checks
    // `wall_delta_us <= 2 * max_behind_us + real_elapsed`. Using `120s / 120s` (the maximum valid
    // ClockBounds) gives a 240s local JumpAhead tolerance and 240s quorum WallAhead spread.
    logkeeper_contract::ClockBounds::new(120_000_000, 120_000_000, 500).unwrap()
}

fn sim_control_spec(seed: u64) -> ProcessSpec {
    let db = Db(uuid::Uuid::from_u128(0x51A0_0000_0000 + u128::from(seed)));
    ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(),
            operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: vec![rtdb_cell::lifecycle::desk::GenesisDatabase {
                access: rtdb_cell::lifecycle::desk::GenesisCreator::for_account(rtdb_auth::ROOT_USERNAME, rtdb_domain::tenant::AccountIncarnation::ROOT),
                name: rtdb_cell_records::name::DatabaseName::parse("simdb").unwrap(),
                database_id: db,
                pool: Pool::new("pool-a"),
                stale_work_bound_micros: None,
                tenant_grants: None,
                explicit_ceilings: Default::default(),
            }],
            clock_bounds: sim_clock_bounds(),
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            configured_access: sim_auth(),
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
        Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => {}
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
            Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => {}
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
    ClientKey::until(Timestamp(effects.wall().now().as_micros().saturating_add(300_000_000)), &nonce).unwrap()
}

async fn execute_keyed_write(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    sql: &str,
    effects: &rtdb_effects::Effects,
) -> std::result::Result<(u64, Timestamp), Anomaly> {
    execute_keyed_ops(handle, catalog, key, &[sql], effects).await
}

async fn execute_keyed_ops(
    handle: &HostHandle,
    catalog: &str,
    key: &ClientKey,
    statements: &[&str],
    effects: &rtdb_effects::Effects,
) -> std::result::Result<(u64, Timestamp), Anomaly> {
    let settings = TransactionSettings {
        access: Some(AccessSettings::ReadWrite(ReadWriteSettings {
            key: Some(key.clone()),
            ..ReadWriteSettings::default()
        })),
        ..Default::default()
    };
    let mut last_err = None;
    let mut held_attachment: Option<rtdb_host::handle::Attachment> = None;
    for attempt in 0..12u64 {
        let active_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", active_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(err);
                    effects
                        .monotonic()
                        .sleep(Duration::from_millis(30 * (attempt + 1).min(8)))
                        .await;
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
            let needs_reattach = matches!(err.kind, Kind::Route(_))
                || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED;
            last_err = Some(err);
            effects
                .monotonic()
                .sleep(Duration::from_millis(25 * (attempt + 1).min(8)))
                .await;
            if needs_reattach {
                if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                    held_attachment = Some(att);
                }
            }
            continue;
        }
        match session.state_mut().commit_tx(None).await {
            Ok(rtdb_session::session::CommitResult::Executed(result)) => {
                if let Some(err) = result.error() {
                    if matches!(err.kind, Kind::Route(_)) {
                        if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                            held_attachment = Some(att);
                        }
                    }
                    last_err = Some(err.clone());
                } else {
                    let tx_key = result.tx_key();
                    return Ok((u64::try_from(tx_key.tx_id.0).unwrap(), tx_key.system_time));
                }
            }
            Ok(other) => panic!("expected synchronous executed commit, got {other:?}"),
            Err(err) => {
                if matches!(err.kind, Kind::Route(_))
                    || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED
                {
                    if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                        held_attachment = Some(att);
                    }
                }
                last_err = Some(err);
            }
        }
        effects
            .monotonic()
            .sleep(Duration::from_millis(30 * (attempt + 1).min(8)))
            .await;
        if attempt >= 3 {
            // Allow real-monotonic keeper silence guards (`quiet_ms = 1000ms`) during a self-seal
            // to elapse without exhausting retries in milliseconds of real time.
            std::thread::sleep(Duration::from_millis(75));
        }
    }
    Err(last_err.expect("write failed without error"))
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
    for attempt in 0..48u64 {
        let current_catalog = held_attachment.as_ref().map_or(catalog, |a| a.catalog());
        let (mut session, newly_attached) =
            match try_open_session(handle, "simdb", current_catalog, effects).await {
                Ok(pair) => pair,
                Err(err) => {
                    last_err = Some(format!("open_session: {err:?}"));
                    effects
                        .monotonic()
                        .sleep(Duration::from_millis(30 * (attempt + 1).min(8)))
                        .await;
                    if let Some(wait) = err.retry_after() {
                        std::thread::sleep(wait.min(Duration::from_millis(250)));
                    } else if attempt >= 3 {
                        std::thread::sleep(Duration::from_millis(75));
                    }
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
                let mut needs_reattach = false;
                while let Some(batch) = match cursor.next_batch().await {
                    Ok(batch) => batch,
                    Err(err) => {
                        needs_reattach = matches!(err.kind, Kind::Route(_) | Kind::Unavailable(UnavailableKind::LogUnavailable))
                            || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED;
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
                    || err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED;
                last_err = Some(format!("query_sql: {err:?}"));
                if needs_reattach {
                    if let Ok(att) = Box::pin(handle.attach("simdb")).await {
                        held_attachment = Some(att);
                    }
                }
            }
        }
        effects
            .monotonic()
            .sleep(Duration::from_millis(30 * (attempt + 1).min(8)))
            .await;
        if attempt >= 3 {
            // Allow real-monotonic keeper silence guards (`quiet_ms = 1000ms`) during a self-seal
            // to elapse without exhausting retries in milliseconds of real time.
            std::thread::sleep(Duration::from_millis(75));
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
                effects.monotonic().sleep(Duration::from_millis(200)).await;
                // Advance real monotonic time alongside virtual retry backoff so logkeeper-keeper's
                // real-time `quiet_ms` silence guard (and LK-4 freshly-restarted keeper boot
                // silence) settles without spinning virtual time past `MAX_WITNESS_STEP` (600s).
                let real_wait = err
                    .retry_after()
                    .map(|d| d.min(Duration::from_millis(1_200)))
                    .unwrap_or(Duration::from_millis(50));
                std::thread::sleep(real_wait);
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
    // Five fault profiles rotate by seed to stress every decorated boundary:
    // 0: balanced full-stack, 1: storage+registers+keys storm, 2: keeper+network+segment-keys storm,
    // 3: skew+failover, 4: boundary-cut + storage/register/key storm across takeover.
    let (keeper_scale, blob_scale, reg_scale, key_scale, net_sever_ppm) = match seed % 5 {
        0 => (1u32, 1u32, 1u32, 1u32, 8_000u32),
        1 => (1, 2, 2, 2, 5_000),
        2 => (2, 1, 1, 2, 15_000),
        3 => (2, 2, 1, 1, 10_000),
        _ => (1, 2, 2, 2, 12_000),
    };
    let keeper_delay_ppm = rng.range_u64(35_000, 100_000) as u32;
    let keeper_lose_ack_ppm = (rng.range_u64(12_000, 35_000) as u32).saturating_mul(keeper_scale);
    let keeper_refuse_ppm = (rng.range_u64(12_000, 35_000) as u32).saturating_mul(keeper_scale);
    let net_delay_ppm = rng.range_u64(25_000, 75_000) as u32;

    FaultPlan::empty()
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                .with_refuse(keeper_refuse_ppm, injected_err.clone())
                .with_lose_ack(keeper_lose_ack_ppm)
                .with_delay(
                    keeper_delay_ppm,
                    Duration::from_millis(2),
                    Duration::from_millis(12),
                ),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("registers").with_operation("put"))
                .with_refuse((rng.range_u64(4_000, 15_000) as u32).saturating_mul(reg_scale), injected_err.clone())
                .with_lose_ack((rng.range_u64(4_000, 15_000) as u32).saturating_mul(reg_scale))
                .with_delay(rng.range_u64(15_000, 45_000) as u32, Duration::from_millis(1), Duration::from_millis(8)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("registers").with_operation("get"))
                .with_refuse((rng.range_u64(3_000, 12_000) as u32).saturating_mul(reg_scale), injected_err.clone())
                .with_delay(rng.range_u64(15_000, 40_000) as u32, Duration::from_millis(1), Duration::from_millis(6)),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("read")).with_delay(
                rng.range_u64(15_000, 50_000) as u32,
                Duration::from_millis(1),
                Duration::from_millis(8),
            ),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("create"))
                .with_refuse((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale), injected_err.clone())
                .with_lose_ack((rng.range_u64(5_000, 18_000) as u32).saturating_mul(blob_scale))
                .with_delay(rng.range_u64(20_000, 60_000) as u32, Duration::from_millis(1), Duration::from_millis(10)),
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
                .with_refuse((rng.range_u64(3_000, 12_000) as u32).saturating_mul(key_scale), injected_err.clone())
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
                ),
        )
}

fn sim_epoch() -> WallTime {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Anchor at the start of the current minute so MemoryMedia's 1-hour TLS certs are valid for rustls verification
    // while keeping repeated runs within the test deterministic under an explicit epoch.
    WallTime::from_secs(((secs / 60) * 60) as i64).unwrap()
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
    for attempt in 1..=20u32 {
        match assemble(make_spec(), make_providers().await.unwrap()).await {
            Ok(assembled) => return assembled,
            Err(error)
                if attempt < 20
                    && error.is(&Kind::Unavailable(UnavailableKind::Unavailable)) =>
            {
                last_err = Some(error);
                std::thread::sleep(Duration::from_millis(50));
                effects.monotonic().sleep(Duration::from_millis(500)).await;
            }
            Err(error) => panic!("assemble({label}) failed on attempt {attempt}: {error:?}"),
        }
    }
    panic!("assemble({label}) exhausted retries: {last_err:?}");
}

fn run_full_cluster_chaos_seed(seed: u64, epoch: WallTime) -> ChaosRunOutcome {
    let mut rng = SimRng::new(Seed(seed));
    let plan = build_chaos_plan(seed, &mut rng);
    let cell = CellMedia::with_epoch_and_clock_bounds(Seed(seed), epoch, sim_clock_bounds(), plan).unwrap();
    let effects = cell.effects();
    let consultation = cell.consultation();

    // Pause dynamic faults during initial cluster bootstrap so Control + Nodes + Follower + Worker register cleanly.
    consultation.set_dynamic_enabled(false);

    let cache_n1 = tempfile::tempdir().unwrap();
    let cache_n2 = tempfile::tempdir().unwrap();
    let cache_f1 = tempfile::tempdir().unwrap();

    let (writes, reads, final_rows) = cell.block_on(async {
        // Bound virtual-time auto-advance rate under `start_paused(true)` so OS preemption of
        // `spawn_blocking` keeper WAL steps under heavy parallel CPU load cannot race virtual
        // time past `idle_park` or keeper `MAX_WITNESS_STEP` (600s).
        let pacer_cancel = tokio_util::sync::CancellationToken::new();
        let pacer_token = pacer_cancel.clone();
        let pacer_clock = Arc::clone(effects.monotonic());
        let pacer = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = pacer_token.cancelled() => break,
                    _ = pacer_clock.sleep(Duration::from_millis(500)) => {
                        std::thread::sleep(Duration::from_millis(3));
                    }
                }
            }
        });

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

        // Enable seeded dynamic faults + randomized keeper clock skew (including 1-of-3 WallAhead interval).
        consultation.set_dynamic_enabled(true);

        let wall_ahead_zone_idx = (rng.next_u64() % 3) as usize;
        let wall_ahead_keeper = members[wall_ahead_zone_idx].keeper;
        assert!(cell.keepers().stop(wall_ahead_keeper));
        // Start the WallAhead keeper over Fresh media so it has no prior `last_signed_us` on disk
        // (avoiding a local X-7 JumpAhead self-disable) while signing +250..300s ahead (> 240s
        // quorum spread) to exercise 1-of-3 WallAhead outlier exclusion and LK-4 empty recovery.
        cell.keepers()
            .start(
                wall_ahead_keeper,
                KeeperMedia::Fresh,
                Skew {
                    offset_micros: rng.range_i64(250_000_000, 300_000_000),
                    rate_ppm: NonZeroU32::new(rng.range_u64(1_000_000, 1_000_400) as u32).unwrap(),
                },
            )
            .unwrap();

        let minor_skew_idx = (wall_ahead_zone_idx + 1) % members.len();
        let minor_skew_keeper = members[minor_skew_idx].keeper;
        assert!(cell.keepers().stop(minor_skew_keeper));
        cell.keepers()
            .start(
                minor_skew_keeper,
                KeeperMedia::Retained,
                Skew {
                    offset_micros: rng.range_i64(-350, 350),
                    rate_ppm: NonZeroU32::new(rng.range_u64(999_500, 1_000_500) as u32).unwrap(),
                },
            )
            .unwrap();

        // Phase 1: Concurrent multi-client writes & linearizable reads on node-1 under dynamic faults + runtime partition.
        let part_keeper_id = members[(wall_ahead_zone_idx + 2) % members.len()].keeper.0;
        let part_filter = SiteFilter::for_domain("keeper")
            .with_process(ProcessIdentity::new("node-1"))
            .with_detail(format!("keeper/{part_keeper_id}"));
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

        let mut phase1_tasks = tokio::task::JoinSet::new();
        for client_id in 0..3usize {
            let h = node1.clone();
            let cat = catalog.clone();
            let eff = effects.clone();
            let cons = consultation.clone();
            phase1_tasks.spawn(async move {
                let mut local_writes = Vec::new();
                let mut local_reads = Vec::new();
                let mut local_unsettled = Vec::new();
                let mut last_ver = 0u64;
                let mut last_ts = Timestamp::MIN;
                for seq in 0..2i64 {
                    let key = (client_id as i64) * 100 + seq + 1;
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
                // Multi-statement atomic transfer under chaos on node-1.
                let from = (client_id as i64 % 3) + 1;
                let to = ((client_id as i64 + 1) % 3) + 1;
                let debit = format!("UPDATE acct SET bal = bal - 5 WHERE _id = {from}");
                let credit = format!("UPDATE acct SET bal = bal + 5 WHERE _id = {to}");
                let xfer_key = write_key(&format!("s{seed}-p1-c{client_id}-xfer"), &eff);
                let _ = execute_keyed_ops(&h, &cat, &xfer_key, &[&debit, &credit], &eff).await;
                (local_writes, local_reads, local_unsettled)
            });
        }

        // Heal the transient single-keeper partition mid-phase so clients experience both partition and recovery.
        effects.monotonic().sleep(Duration::from_millis(80)).await;
        consultation.heal_call(&part_filter);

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

        // Wipe and restart the WallAhead keeper over Fresh media at Skew::NONE to exercise LK-4
        // silent empty restart + quorum repair while returning it cleanly to nominal clock tolerance.
        log_phase("stopping wall_ahead_keeper");
        assert!(cell.keepers().stop(wall_ahead_keeper));
        log_phase("starting wall_ahead_keeper (Fresh)");
        cell.keepers()
            .start(wall_ahead_keeper, KeeperMedia::Fresh, Skew::NONE)
            .unwrap();

        // Let logkeeper-keeper's real-monotonic silence guard (`quiet_ms = 1000ms`, covering both
        // node-1 silence and the freshly-booted LK-4 keeper's startup quiet window) elapse while
        // virtual time is paused, THEN advance virtual time past member_ttl (6s) + 2q (2s) so
        // node-2 observes node-1 expired with keepers already silent.
        std::thread::sleep(Duration::from_millis(1_150));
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
        oracle.record_read(post_takeover_read);

        // Phase 3: Post-takeover chaos with another keeper restart + concurrent inserts & updates on node-2.
        let second_restart_keeper = members[(wall_ahead_zone_idx + 3) % members.len()].keeper;
        assert!(cell.keepers().stop(second_restart_keeper));
        cell.keepers()
            .start(
                second_restart_keeper,
                KeeperMedia::Retained,
                Skew {
                    offset_micros: rng.range_i64(-250, 250),
                    rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
                },
            )
            .unwrap();

        let mut phase3_tasks = tokio::task::JoinSet::new();
        for client_id in 0..3usize {
            let h = node2.clone();
            let cat = catalog2.clone();
            let eff = effects.clone();
            let cons = consultation.clone();
            let existing_keys = Arc::clone(&post_takeover_keys);
            phase3_tasks.spawn(async move {
                let mut local_writes = Vec::new();
                let mut local_reads = Vec::new();
                let mut local_unsettled = Vec::new();
                let mut last_ver = pre_kill_ver;
                let mut last_ts = pre_kill_ts;

                // Insert a new key and update an existing key to test bitemporal overwrite after takeover.
                let new_key = (client_id as i64) * 100 + 50;
                let new_val = format!("p3-s{seed}-c{client_id}-new");
                let new_nonce = write_key(&format!("s{seed}-p3-c{client_id}-ins"), &eff);
                let ins_sql = format!("INSERT INTO docs (_id, val) VALUES ({new_key}, '{new_val}')");
                let mut inserted_new = false;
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
                if let Some(upd_key) = target_upd_key {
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
                // Multi-statement atomic transfer after failover on node-2.
                let from = ((client_id as i64 + 1) % 3) + 1;
                let to = ((client_id as i64 + 2) % 3) + 1;
                let debit = format!("UPDATE acct SET bal = bal - 3 WHERE _id = {from}");
                let credit = format!("UPDATE acct SET bal = bal + 3 WHERE _id = {to}");
                let xfer_key = write_key(&format!("s{seed}-p3-c{client_id}-xfer"), &eff);
                let _ = execute_keyed_ops(&h, &cat, &xfer_key, &[&debit, &credit], &eff).await;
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

        for (client_id, key, val, nonce, sql) in unsettled {
            if let Ok((ver, ts)) = execute_keyed_write(&node2, &catalog2, &nonce, &sql, &effects).await {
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
        }

        let (max_ver, max_ts) = oracle.latest_committed();
        let final_read =
            linearizable_read_docs(&node2, &catalog2, "final-quiescent", max_ver, max_ts, &effects, &consultation)
                .await;
        oracle.verify_strict(seed, &final_read);

        // Verify ordered-index agreement and bitemporal history non-overlap at quiescence.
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

            // Check bitemporal history: every open version equals final_read and no two versions of one key overlap.
            let mut hist_cursor = session
                .query_sql(
                    "SELECT _id, val, _system_from, _system_to FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF TIMESTAMP '2200-01-01T00:00:00Z'",
                    vec![],
                )
                .await
                .unwrap();
            let mut by_key: BTreeMap<i64, Vec<(i64, Option<i64>, String)>> = BTreeMap::new();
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
                    by_key.entry(id).or_default().push((from, to, val));
                }
            }
            let mut open_from_hist = BTreeMap::new();
            for (id, mut versions) in by_key {
                versions.sort_by_key(|(from, _, _)| *from);
                for pair in versions.windows(2) {
                    let prev_to = pair[0].1.unwrap_or_else(|| {
                        panic!("seed {seed}: _id {id} has open version before {:?}", pair[1]);
                    });
                    assert!(
                        pair[0].0 < prev_to && prev_to <= pair[1].0,
                        "seed {seed}: _id {id} overlapping/inverted versions: {:?} -> {:?}",
                        pair[0],
                        pair[1]
                    );
                }
                for (_, to, val) in versions {
                    if to.is_none() {
                        assert!(
                            open_from_hist.insert(id, val).is_none(),
                            "seed {seed}: _id {id} has multiple open versions"
                        );
                    }
                }
            }
            assert_eq!(
                open_from_hist, final_read.rows,
                "seed {seed}: FOR SYSTEM_TIME ALL open versions disagree with final quiescent read"
            );

            // Verify acct balance conservation across failover.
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
            assert_eq!(total_bal, 300, "seed {seed}: acct balance sum diverged from 300");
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
        pacer_cancel.cancel();
        let _ = pacer.await;
        log_phase("shutdown complete");

        (oracle.writes, oracle.reads, final_rows)
    });

    ChaosRunOutcome {
        writes,
        reads,
        final_rows,
        trace: cell.trace(),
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
    (first..first + count).collect()
}

#[test]
fn full_cluster_multi_seed_chaos_dst_preserves_linearizability_and_bitemporal_monotonicity() {
    let epoch = sim_epoch();
    let seeds = configured_sim_seeds();
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZeroUsize::get)
        .min(seeds.len().max(1))
        .min(4);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            handles.push(scope.spawn(|| {
                loop {
                    if failed.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(&seed) = seeds.get(idx) else { break };
                    let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        run_full_cluster_chaos_seed(seed, epoch)
                    })) {
                        Ok(outcome) => outcome,
                        Err(payload) => {
                            failed.store(true, std::sync::atomic::Ordering::Release);
                            std::panic::resume_unwind(payload);
                        }
                    };
                    assert!(
                        outcome.writes.len() >= 4,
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
}

#[test]
fn seeded_dynamic_faults_over_cell_media_replay_identical_trace_and_shrink() {
    use logkeeper_contract::{CellId, DbId, DbRef, DomainId, HeadVersion, Key32, PoolId, PoolName, SegmentId};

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
            let db = DbRef {
                cell: CellId::new(MEMORY_CELL).unwrap(),
                pool: PoolId::new(DomainId::new("memory").unwrap(), PoolName::new("pool-a").unwrap()),
                db: DbId(11),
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
                    .create(&db, SegmentId(u128::from(i + 1)), HeadVersion(1), &key)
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
fn full_cluster_chaos_seed_converges_consistently_across_repeated_runs() {
    let epoch = sim_epoch();
    let first = run_full_cluster_chaos_seed(7, epoch);
    let second = run_full_cluster_chaos_seed(7, epoch);
    // Both runs pass the full strict linearizability, durability, bitemporal history,
    // ordered-index, and balance-conservation oracles; verify both converged with
    // boot + post-takeover state and injected faults across the full stack.
    for (label, run) in [("first", &first), ("second", &second)] {
        assert_eq!(
            run.final_rows.get(&0).map(String::as_str),
            Some("boot-7"),
            "{label}: boot row lost"
        );
        assert!(!run.reads.is_empty(), "{label}: expected linearizable reads");
        assert!(!run.writes.is_empty(), "{label}: expected committed writes");
        assert!(
            run.trace.iter().any(|e| e.outcome != TraceOutcome::Proceed),
            "{label}: expected injected faults in trace"
        );
        for w in &run.writes {
            assert!(
                run.final_rows.contains_key(&w.key),
                "{label}: committed key {} missing from final rows",
                w.key
            );
        }
    }
}

#[test]
fn full_cluster_boundary_cut_fault_and_double_failover_dst() {
    let epoch = sim_epoch();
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
            let pacer_cancel = tokio_util::sync::CancellationToken::new();
            let pacer_token = pacer_cancel.clone();
            let pacer_clock = Arc::clone(effects.monotonic());
            let pacer = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = pacer_token.cancelled() => break,
                        _ = pacer_clock.sleep(Duration::from_millis(500)) => {
                            std::thread::sleep(Duration::from_millis(3));
                        }
                    }
                }
            });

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

            let (node3, node3_driver) = assemble_with_retry(
                || sim_node_spec(&cell, cache_n3.path().to_owned(), "zone-c"),
                || cell.providers(ProcessIdentity::new("node-3"), "pool-a"),
                &effects,
                "df-node-3",
            )
            .await;
            let node3_task = tokio::spawn(node3_driver.run());

            let (follower1, follower1_driver) = assemble(
                sim_follower_spec(&cell, cache_f1.path().to_owned(), "zone-c"),
                cell.follower_providers(ProcessIdentity::new("follower-1"), "pool-a").await.unwrap(),
            )
            .await
            .unwrap();
            let follower1_task = tokio::spawn(follower1_driver.run());

            node1.lifecycle().serving().await.unwrap();
            node2.lifecycle().serving().await.unwrap();
            node3.lifecycle().serving().await.unwrap();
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

            std::thread::sleep(Duration::from_millis(1_150));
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

            // Failover 2: kill node-2 and verify node-3 replays the entire chain cleanly.
            drop(att2);
            let mut n2_life = node2.lifecycle();
            node2.kill();
            assert_eq!(n2_life.stopped().await, HostExit::Killed);
            node2_task.await.unwrap().unwrap();

            consultation.heal_all();
            consultation.set_dynamic_enabled(false);
            std::thread::sleep(Duration::from_millis(1_150));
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
            pacer_cancel.cancel();
            let _ = pacer.await;
        });
    }
}
