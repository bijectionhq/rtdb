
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
    let cell = CellMedia::new(Seed(101), FaultPlan::empty()).unwrap();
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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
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
    let mut last_err = match server.node().session(catalog, Arc::clone(&principal)) {
        Ok(session) => return Ok((session, None)),
        Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => err,
        Err(err) => return Err(err),
    };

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
            Ok(session) => return Ok((session, None)),
            Err(err) if err.code == rtdb_auth::errors::DATABASE_NOT_GRANTED => last_err = err,
            Err(err) => return Err(err),
        }
    }

    // If the seat was withdrawn/parked rather than reopening, re-attach at most once per attempt
    // and hold the returned `Attachment` alive for the duration of the session operation.
    if let Ok(attachment) = Box::pin(handle.attach(db_name)).await {
        let attached_catalog = attachment.catalog().to_owned();
        match server
            .node()
            .session(&attached_catalog, Arc::clone(&principal))
        {
            Ok(session) => return Ok((session, Some(attachment))),
            Err(err) => last_err = err,
        }
    }

    Err(last_err)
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
        let stage = session
            .state_mut()
            .execute_operation(TxOp::sql(sql.to_owned(), None))
            .await;
        if let Err(err) = stage {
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
) -> ObservedRead {
    let mut last_err: Option<String> = None;
    let mut held_attachment: Option<rtdb_host::handle::Attachment> = None;
    for attempt in 0..20u64 {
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
                        needs_reattach = matches!(err.kind, Kind::Route(_))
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
                let needs_reattach = matches!(err.kind, Kind::Route(_))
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
    panic!("linearizable read '{reader}' could not complete after retries (last_err={last_err:?})");
}

async fn attach_with_retry(
    handle: &HostHandle,
    name: &str,
    phase: &str,
    effects: &rtdb_effects::Effects,
    consultation: &rtdb_effects::deterministic::Consultation,
) -> rtdb_host::handle::Attachment {
    for _ in 0..40 {
        match handle.attach(name).await {
            Ok(attachment) => return attachment,
            Err(_) => {
                effects.monotonic().sleep(Duration::from_millis(200)).await;
                // Advance a small slice of real monotonic time alongside virtual retry backoff so
                // logkeeper-keeper's real-time `quiet_ms` silence guard settles without spinning
                // virtual time past `MAX_WITNESS_STEP` (600s).
                std::thread::sleep(Duration::from_millis(50));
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
    let target_keeper = format!("keeper/{}", rng.range_u64(0, 5));
    let keeper_delay_ppm = rng.range_u64(40_000, 120_000) as u32;
    let keeper_lose_ack_ppm = rng.range_u64(15_000, 50_000) as u32;
    let keeper_refuse_ppm = rng.range_u64(15_000, 45_000) as u32;
    let net_delay_ppm = rng.range_u64(25_000, 80_000) as u32;
    let net_sever_ppm = if seed % 3 == 0 { 15_000 } else { 5_000 };

    FaultPlan::empty()
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("keeper").with_detail(target_keeper))
                .with_refuse(keeper_refuse_ppm, injected_err)
                .with_lose_ack(keeper_lose_ack_ppm)
                .with_delay(
                    keeper_delay_ppm,
                    Duration::from_millis(2),
                    Duration::from_millis(12),
                ),
        )
        .with_call_policy(
            CallPolicy::new(SiteFilter::for_domain("blob").with_operation("get")).with_delay(
                rng.range_u64(15_000, 50_000) as u32,
                Duration::from_millis(1),
                Duration::from_millis(8),
            ),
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

fn run_full_cluster_chaos_seed(seed: u64, epoch: WallTime) -> ChaosRunOutcome {
    let mut rng = SimRng::new(Seed(seed));
    let plan = build_chaos_plan(seed, &mut rng);
    let cell = CellMedia::with_epoch(Seed(seed), epoch, plan).unwrap();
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

        let (node1, node1_driver) = assemble(
            sim_node_spec(&cell, cache_n1.path().to_owned(), "zone-a"),
            cell.providers(ProcessIdentity::new("node-1"), "pool-a")
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let node1_task = tokio::spawn(node1_driver.run());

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

        node1.lifecycle().serving().await.unwrap();
        follower1.lifecycle().serving().await.unwrap();
        worker1.lifecycle().serving().await.unwrap();
        control.lifecycle().serving().await.unwrap();

        let att1 = attach_with_retry(&node1, "simdb", "phase1-node1", &effects, &consultation).await;
        let catalog = att1.catalog().to_owned();

        // Bring up standby writer node-2 in the same pool for mid-run failover takeover.
        let (node2, node2_driver) = assemble(
            sim_node_spec(&cell, cache_n2.path().to_owned(), "zone-b"),
            cell.providers(ProcessIdentity::new("node-2"), "pool-a")
                .await
                .unwrap(),
        )
        .await
        .unwrap();
        let node2_task = tokio::spawn(node2_driver.run());
        node2.lifecycle().serving().await.unwrap();

        let mut oracle = LinearizabilityOracle::default();
        let mut unsettled: Vec<(usize, i64, String, ClientKey, String)> = Vec::new();

        // Seed an initial row so the `docs` table exists before concurrent chaos begins.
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
        cell.keepers()
            .start(
                wall_ahead_keeper,
                KeeperMedia::Retained,
                Skew {
                    // Exceeds quiet_ms (1_000_000 us) on 1-of-3 zones -> exercises WallAhead recovery path.
                    offset_micros: rng.range_i64(2_500_000, 4_500_000),
                    rate_ppm: NonZeroU32::new(rng.range_u64(1_000_000, 1_002_000) as u32).unwrap(),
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
        let part_filter = SiteFilter::for_domain("keeper")
            .with_process(ProcessIdentity::new("node-1"))
            .with_detail(format!("keeper/{}", (wall_ahead_zone_idx + 2) % 6));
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
                    )
                    .await;
                    last_ver = last_ver.max(read.cut_version);
                    last_ts = last_ts.max(read.cut_system_time);
                    local_reads.push(read);
                }
                (local_writes, local_reads, local_unsettled)
            });
        }

        // Heal the transient single-keeper partition mid-phase so clients experience both partition and recovery.
        effects.monotonic().sleep(Duration::from_millis(80)).await;
        consultation.heal_call(&part_filter);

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

        // Phase 2: Kill writer node-1 mid-run, advance past member_ttl + 2q, failover takeover onto node-2!
        let (pre_kill_ver, pre_kill_ts) = oracle.latest_committed();
        drop(att1);
        let mut node1_life = node1.lifecycle();
        node1.kill();
        assert_eq!(node1_life.stopped().await, HostExit::Killed);
        node1_task.await.unwrap().unwrap();

        // First let logkeeper-keeper's real-monotonic silence guard (`quiet_ms = 1000ms`) elapse
        // while virtual time is paused (node-1 is already dead), THEN advance virtual time past
        // member_ttl (6s) + 2q (2s) so node-2 observes node-1 expired with keepers already silent
        // and never spins virtual retries past `MAX_WITNESS_STEP` (600s).
        std::thread::sleep(Duration::from_millis(1_150));
        effects.monotonic().sleep(Duration::from_secs(10)).await;

        // Heal the WallAhead keeper back into nominal tolerance on restart so takeover + post-takeover run cleanly.
        assert!(cell.keepers().stop(wall_ahead_keeper));
        cell.keepers()
            .start(wall_ahead_keeper, KeeperMedia::Retained, Skew::NONE)
            .unwrap();

        let att2 = attach_with_retry(&node2, "simdb", "phase2-node2", &effects, &consultation).await;
        let catalog2 = att2.catalog().to_owned();
        let post_takeover_read = linearizable_read_docs(
            &node2,
            &catalog2,
            "post-takeover",
            pre_kill_ver,
            pre_kill_ts,
            &effects,
        )
        .await;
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
            phase3_tasks.spawn(async move {
                let mut local_writes = Vec::new();
                let mut local_reads = Vec::new();
                let mut local_unsettled = Vec::new();
                let mut last_ver = pre_kill_ver;
                let mut last_ts = pre_kill_ts;

                // Insert a new key and update a Phase-1 key to test bitemporal overwrite after takeover.
                let new_key = (client_id as i64) * 100 + 50;
                let new_val = format!("p3-s{seed}-c{client_id}-new");
                let new_nonce = write_key(&format!("s{seed}-p3-c{client_id}-ins"), &eff);
                let ins_sql = format!("INSERT INTO docs (_id, val) VALUES ({new_key}, '{new_val}')");
                match execute_keyed_write(&h, &cat, &new_nonce, &ins_sql, &eff).await {
                    Ok((ver, ts)) => {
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

                let upd_key = (client_id as i64) * 100 + 1;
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

                let read = linearizable_read_docs(
                    &h,
                    &cat,
                    &format!("p3-c{client_id}-r"),
                    last_ver,
                    last_ts,
                    &eff,
                )
                .await;
                local_reads.push(read);
                (local_writes, local_reads, local_unsettled)
            });
        }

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
            linearizable_read_docs(&node2, &catalog2, "final-quiescent", max_ver, max_ts, &effects)
                .await;
        oracle.verify_strict(seed, &final_read);
        let final_rows = final_read.rows;

        // Clean shutdown of remaining processes.
        pacer_cancel.cancel();
        let _ = pacer.await;
        drop(att2);
        node2.shutdown();
        follower1.shutdown();
        worker1.shutdown();
        control.shutdown();
        node2_task.await.unwrap().unwrap();
        follower1_task.await.unwrap().unwrap();
        worker1_task.await.unwrap().unwrap();
        control_task.await.unwrap().unwrap();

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
    (1..=count).collect()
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
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            handles.push(scope.spawn(|| {
                loop {
                    let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(&seed) = seeds.get(idx) else { break };
                    let outcome = run_full_cluster_chaos_seed(seed, epoch);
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
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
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
    assert_eq!(first.final_rows, second.final_rows);
    assert!(!first.reads.is_empty());
    assert!(!second.reads.is_empty());
    assert!(first.trace.iter().any(|e| e.outcome != TraceOutcome::Proceed));
    assert!(second.trace.iter().any(|e| e.outcome != TraceOutcome::Proceed));
}
