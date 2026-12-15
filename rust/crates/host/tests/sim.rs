
//! Deterministic whole-system simulation scenarios over [`support::CellMedia`] and
//! [`rtdb_host::assemble::assemble`] (Pass O §3.2, N8, N9, N10, X9).
//!
//! Every scenario runs on `DeterministicEffects` with `CellMedia`'s exhaustively decorated
//! `Providers`; fault-free scenarios pass `FaultPlan::empty()`, and fixed fault cases assert both
//! the fault's observable outcome and its replay trace entry.

mod support;

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_effects::{
    Skew, Skewed, WallClock, WallTime,
    deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome, replay,
    },
};
use rtdb_host::{
    assemble::assemble,
    driver::HostExit,
    providers::Providers,
    spec::{NodeSections, ProcessSpec, Role},
};
use rtdb_log::memory::KeeperMedia;
use rtdb_store::register::RegisterStore;
use support::CellMedia;

fn minimal_node_spec(cell: &CellMedia, cache_dir: std::path::PathBuf) -> ProcessSpec {
    let mut configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml("healthz: null\ncompactor: {threads: 0}").unwrap(),
        std::time::UNIX_EPOCH,
    )
    .unwrap();
    configuration.pgwire = None;
    configuration.grpc = None;
    let allocation_limit_bytes = 256 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
    ProcessSpec {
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
            peer_cache: None,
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
