//! The SHARD-v2 laws over the protocol model (V2, V3, V5', V6', V7', V9, V9', V10, V11), at N ∈ {1, 2, 4}: random schedules
//! over random placements hold them, with home coordinating cross-shard transactions too; each injected fault is drawn, N = 1
//! adds no record, and every law has a mutation control that a deliberate defect breaks.

use rtdb_format::log_record::shard::ShardId;

use super::history::{Body, CopyOf, History};
use super::laws;
use super::protocol::{self, ProtoBugs, ProtoConfig, ProtoFaults, ProtoRun};

fn checked(run: &ProtoRun, what: &str) {
    if let Err(violation) = run.check() {
        panic!("{what}: {violation}; faults: {}", run.faults());
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// Every law holds over random schedules with cross-shard transactions, readers, gating globals and no other fault.
    fn the_v2_laws_hold_without_faults(topology) {
        let run = protocol::run(&ProtoConfig::new(topology.shards, topology.seed).with_faults(ProtoFaults { global: 2, ..ProtoFaults::NONE }));
        checked(&run, &format!("{topology:?}"));
        assert!(!run.history.acks.is_empty(), "{topology:?}: the run answered nothing");
        if topology.is_base_case() {
            laws::n1_is_today(&run.history).unwrap();
        }
    }
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// Every law holds under lost frames, replies, holds and decisions, slow, dead and silent shards, coordinator crashes,
    /// gating globals (some lost with home crashing), and home failover with a zombie old home.
    fn the_v2_laws_hold_under_every_fault(topology) {
        let run = protocol::run(&ProtoConfig::new(topology.shards, topology.seed).with_faults(ProtoFaults::ALL));
        checked(&run, &format!("{topology:?}"));
        if topology.is_base_case() {
            laws::n1_is_today(&run.history).unwrap();
        }
    }
}

#[test]
fn each_fault_workload_holds_every_law_and_is_drawn() {
    type Workload = fn(ProtoConfig) -> ProtoConfig;
    let workloads: [(&str, Workload, &str); 6] = [
        ("coordinator crash", ProtoConfig::coordinator_crashes, "coordinator"),
        ("home crash in an Xact it coordinates", ProtoConfig::home_crashes, "home crashed"),
        ("lost hold acknowledgement", ProtoConfig::lost_hold_acks, "dropped a HoldAck"),
        ("zombie home", ProtoConfig::zombie_homes, "zombie old home"),
        ("shard that never registers", ProtoConfig::silent_shards, "failed over to epoch"),
        ("gating global", ProtoConfig::gating_globals, "global"),
    ];
    for (name, workload, drawn) in workloads {
        let mut seen = false;
        for seed in 1..=24 {
            for shards in [2, 4] {
                let run = protocol::run(&workload(ProtoConfig::new(shards, seed)));
                checked(&run, &format!("{name}, N = {shards}, seed {seed}"));
                seen |= run.faults().contains(drawn);
            }
        }
        assert!(seen, "{name}: no seed drew the fault ({drawn})");
    }
}

#[test]
fn a_cross_shard_transaction_has_one_copy_at_every_participant_and_some_commit_and_some_void() {
    let (mut committed, mut voided) = (false, false);
    for seed in 1..=32 {
        let run = protocol::run(&ProtoConfig::new(4, seed).coordinator_crashes());
        checked(&run, &format!("seed {seed}"));
        for record in &run.history.log {
            match &record.body {
                Body::Xact { outcome: rtdb_format::log_record::shard::XactOutcome::Commit, .. } => committed = true,
                Body::Copy { kind: super::history::CopyOf::Void, .. } => voided = true,
                _ => {}
            }
        }
    }
    assert!(committed && voided, "a crashed coordinator leaves both committed and voided transactions across seeds");
}

#[test]
fn readers_report_completeness_and_marks_are_written_only_on_demand_or_at_a_lease() {
    let mut reported = false;
    for seed in 1..=24 {
        let run = protocol::run(&ProtoConfig::new(4, seed));
        checked(&run, &format!("seed {seed}"));
        reported |= !run.history.reports.is_empty();
    }
    assert!(reported, "some reader reported every shard complete from a Mark");
}

#[test]
fn n1_adds_no_record_no_event_and_every_frame_is_at_its_log_position() {
    for seed in 1..=16 {
        let config = ProtoConfig::new(1, seed).with_faults(ProtoFaults::ALL);
        for config in [config, config.with_home_xacts().with_placement().with_ties(), config.home_crashes().with_placement()] {
            let run = protocol::run(&config);
            checked(&run, &format!("N = 1, seed {seed}"));
            laws::n1_is_today(&run.history).unwrap();
            let history = &run.history;
            assert!(history.log.iter().all(|record| matches!(record.body, Body::Tx { .. })), "seed {seed}: only today's frames");
            assert!(!history.log.iter().any(|record| matches!(
                record.body, Body::Mark { .. } | Body::Xact { .. } | Body::Copy { .. } | Body::Seal { .. } | Body::Global { .. } | Body::Place { .. },
            )), "seed {seed}: no Mark, Xact, beacon or epoch record at N = 1");
            assert!(history.log.iter().all(|record| record.version().unwrap().0 == record.lsn.0), "seed {seed}: version is the log position");
            assert!(history.xacts.is_empty() && history.reports.is_empty() && history.globals.is_empty() && history.registrations.is_empty());
            assert!(history.fences.is_empty() && history.hold_acks.is_empty() && history.gate_refusals.is_empty() && history.dependents.is_empty());
        }
    }
}

#[test]
fn a_seed_replays_the_same_protocol_history_and_its_plan_replays_it_too() {
    for shards in [1, 2, 4] {
        let config = ProtoConfig::new(shards, 9).with_faults(ProtoFaults::ALL);
        let first = protocol::run(&config);
        let second = protocol::run(&config);
        assert_eq!(first.history, second.history, "N = {shards}: one seed, one run");
        assert_eq!(protocol::replay(&config, &first.plan).history, first.history, "N = {shards}: the plan replays the run");
    }
}

/// V10: shard `shard`'s log, with `count` plain transactions of its own, beside `elsewhere` transactions of the others.
fn beside(config: ProtoConfig, shard: ShardId, count: usize, elsewhere: usize) -> ProtoRun {
    protocol::run(&config.with_focus(shard, count, elsewhere))
}

#[test]
fn v10_a_shard_s_log_bytes_do_not_depend_on_other_shards_traffic() {
    for shards in [2, 4] {
        for seed in 1..=12 {
            let shard = ShardId(1);
            let config = ProtoConfig::new(shards, seed);
            let alone = beside(config, shard, 12, 0);
            let busy = beside(config, shard, 12, 90);
            checked(&alone, "alone");
            checked(&busy, "beside heavy traffic");
            laws::v10_independent(&alone.history, &busy.history, shard).unwrap();
            assert!(!laws::stream_content(&alone.history, shard).is_empty(), "the shard's own writes are in its log");
        }
    }
}

/// Some seed in the first `seeds` breaks `law` when `config` runs: the law's check is not vacuous.
fn some_seed_breaks(law: fn(&History) -> laws::Checked, config: impl Fn(u64) -> ProtoConfig, seeds: u64) -> bool {
    (1..=seeds).any(|seed| law(&protocol::run(&config(seed)).history).is_err())
}

#[test]
fn mutation_control_v5_a_mark_that_omits_owed_copies_is_caught() {
    let bugs = ProtoBugs { omit_owed_copies: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v5_owed_completeness, |seed| ProtoConfig::new(4, seed).with_cross(800).with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v5_releasing_a_grant_without_fencing_the_database_is_caught() {
    let bugs = ProtoBugs { release_unfenced: true, ..ProtoBugs::NONE };
    let faults = ProtoFaults { drop_append: 4, drop_reply: 4, ..ProtoFaults::NONE };
    assert!(some_seed_breaks(laws::v5_owed_completeness, |seed| ProtoConfig::new(4, seed).with_faults(faults).with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v7_a_frame_above_v_before_the_copy_is_caught() {
    let bugs = ProtoBugs { append_above_copy: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v7_xact_atomic, |seed| ProtoConfig::new(4, seed).with_cross(800).with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v7_a_void_decided_by_timeout_alone_is_caught() {
    let bugs = ProtoBugs { void_on_timeout: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v7_xact_atomic, |seed| ProtoConfig::new(4, seed).coordinator_crashes().with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v7_a_grant_before_the_hold_is_acknowledged_is_caught() {
    let bugs = ProtoBugs { grant_before_ack: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v7_xact_atomic, |seed| ProtoConfig::new(4, seed).lost_hold_acks().with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v9_a_new_home_that_grants_before_every_shard_registered_is_caught() {
    let bugs = ProtoBugs { grant_before_registered: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v9_failover, |seed| ProtoConfig::new(4, seed).silent_shards().with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v9_a_shard_that_accepts_an_older_home_epoch_is_caught() {
    let bugs = ProtoBugs { accept_old_epoch: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v9_failover, |seed| ProtoConfig::new(4, seed).zombie_homes().with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v9_a_zombie_granting_above_its_lease_is_caught() {
    let bugs = ProtoBugs { ignore_lease: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v9_failover, |seed| ProtoConfig::new(4, seed).zombie_homes().with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v6_a_place_that_gates_every_shard_is_caught() {
    let bugs = ProtoBugs { place_gates_all: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v6_gate, |seed| ProtoConfig::new(4, seed).gating_globals().with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v6_an_erase_that_stops_gating_before_it_is_applied_is_caught() {
    let bugs = ProtoBugs { erase_unblocks_at_append: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v6_gate, |seed| ProtoConfig::new(4, seed).gating_globals().with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v6_a_resumed_home_that_forgets_an_armed_global_is_caught() {
    let bugs = ProtoBugs { forget_gating: true, ..ProtoBugs::NONE };
    let faults = ProtoFaults { global: 2, lost_global: 6, ..ProtoFaults::NONE };
    assert!(some_seed_breaks(laws::v6_gate, |seed| ProtoConfig::new(4, seed).with_faults(faults).with_bugs(bugs), 128));
}

#[test]
fn mutation_control_v10_an_idle_marker_that_follows_other_shards_traffic_is_caught() {
    let bugs = ProtoBugs { idle_markers: true, ..ProtoBugs::NONE };
    let broken = (1..=12).any(|seed| {
        let config = ProtoConfig::new(4, seed).with_bugs(bugs);
        let alone = beside(config, ShardId(1), 12, 0);
        let busy = beside(config, ShardId(1), 12, 90);
        laws::v10_independent(&alone.history, &busy.history, ShardId(1)).is_err()
    });
    assert!(broken);
}

#[test]
fn v5_v7_and_v6_flag_a_hand_built_history() {
    use super::history::{GlobalEnd, GlobalEvent, GlobalKind, GrantEvent, XactGrant};
    use rtdb_value::coord::Version;
    let late = History {
        shards: 2,
        reports: vec![super::history::Report { version: Version(5), shards: vec![ShardId(1)], step: 1 }],
        ..History::default()
    };
    laws::v5_owed_completeness(&late).expect("a report with nothing landing later holds");
    let missing = History {
        shards: 2,
        xacts: vec![XactGrant { version: Version(3), home_epoch: 1, coordinator: ShardId(1), participants: vec![ShardId(0)], step: 1 }],
        ..History::default()
    };
    assert_eq!(laws::v7_xact_atomic(&missing).unwrap_err().law, "V7'", "a participant with no copy is not atomic");
    let ungated = History {
        shards: 2,
        grants: vec![GrantEvent { home_epoch: 1, shard: ShardId(1), version: Version(9), step: 4 }],
        globals: vec![GlobalEvent { vg: Version(6), kind: GlobalKind::Erase, reach: vec![ShardId(1)], assigned: 2, ended: None }],
        ..History::default()
    };
    assert_eq!(laws::v6_gate(&ungated).unwrap_err().law, "V6'", "a grant above a global that never ended");
    let ended = History {
        globals: vec![GlobalEvent { ended: Some((3, GlobalEnd::Abandoned)), ..ungated.globals[0].clone() }],
        ..ungated
    };
    laws::v6_gate(&ended).expect("a global found never to have landed no longer gates");
}

crate::multi::shard::model::matrix::shard_matrix! {
    /// Every law holds with home coordinating cross-shard transactions too, over a random placement with spans handed
    /// between shards, a sequencer that ties, and every fault including home crashing inside an `Xact`.
    fn the_v2_laws_hold_with_home_coordinating_over_random_placements(topology) {
        let faults = ProtoFaults { global: 4, home_xact_crash: 4, ..ProtoFaults::ALL };
        let run = protocol::run(&ProtoConfig::of(&topology).with_home_xacts().with_ties().with_faults(faults));
        checked(&run, &format!("{topology:?}"));
        assert!(!run.history.acks.is_empty(), "{topology:?}: the run answered nothing");
        if topology.is_base_case() {
            laws::n1_is_today(&run.history).unwrap();
        }
    }
}

/// Whether the `Xact` home coordinated at `v` is in home's stream.
fn home_xact_is_durable(history: &History, v: rtdb_value::coord::Version) -> bool {
    history.log.iter().any(|record| matches!(&record.body, Body::Xact { shard, .. } if *shard == ShardId::HOME)
        && record.version().is_ok_and(|at| at.0 == v.0 + 1))
}

#[test]
fn home_coordinates_xacts_and_commits_them_everywhere() {
    let mut committed = false;
    for seed in 1..=24 {
        for shards in [2, 4] {
            let run = protocol::run(&ProtoConfig::new(shards, seed).with_home_xacts().with_cross(800));
            checked(&run, &format!("N = {shards}, seed {seed}"));
            committed |= run.history.xacts.iter().any(|grant| grant.coordinator == ShardId::HOME && home_xact_is_durable(&run.history, grant.version));
        }
    }
    assert!(committed, "some home-coordinated Xact became durable and every participant holds its copy");
}

#[test]
fn a_home_crash_inside_an_xact_commits_it_everywhere_or_voids_it_everywhere() {
    let (mut committed, mut voided) = (false, false);
    for seed in 1..=64 {
        for shards in [2, 4] {
            let run = protocol::run(&ProtoConfig::new(shards, seed).home_crashes());
            checked(&run, &format!("N = {shards}, seed {seed}"));
            if !run.faults().contains("home crashed") { continue; }
            for grant in run.history.xacts.iter().filter(|grant| grant.coordinator == ShardId::HOME) {
                let durable = home_xact_is_durable(&run.history, grant.version);
                let kinds: Vec<CopyOf> = run.history.log.iter().filter_map(|record| match &record.body {
                    Body::Copy { shard, kind, .. } if grant.participants.contains(shard) && record.version().is_ok_and(|at| at == grant.version) => Some(*kind),
                    _ => None,
                }).collect();
                if durable {
                    committed |= !kinds.is_empty() && kinds.iter().all(|kind| *kind != CopyOf::Void);
                } else {
                    voided |= !kinds.is_empty() && kinds.iter().all(|kind| *kind == CopyOf::Void);
                }
            }
        }
    }
    assert!(committed, "a home crash after the Xact append left a transaction every participant took a decision copy of");
    assert!(voided, "a home crash before the Xact append left a transaction every participant voided");
}

#[test]
fn a_place_between_two_shards_hands_a_span_over_while_the_run_goes_on() {
    let moved = (1..=24).any(|seed| {
        let run = protocol::run(&ProtoConfig::new(4, seed).with_placement().gating_globals());
        checked(&run, &format!("N = 4, seed {seed}"));
        run.history.log.iter().skip_while(|record| !matches!(record.body, Body::Mark { .. })).any(|record| matches!(record.body, Body::Place { .. }))
    });
    assert!(moved, "some run handed a span over after its first Mark");
}

#[test]
fn v11_a_sequencer_that_ties_breaks_no_law_and_some_run_holds_equal_times_at_consecutive_versions() {
    let tied = (1..=16).any(|seed| {
        let run = protocol::run(&ProtoConfig::new(4, seed).with_ties());
        checked(&run, &format!("ties, N = 4, seed {seed}"));
        let mut times: Vec<i64> = run.history.log.iter().filter_map(|record| match record.body {
            Body::Tx { time, .. } => Some(time),
            _ => None,
        }).collect();
        times.sort_unstable();
        times.windows(2).any(|pair| pair[0] == pair[1])
    });
    assert!(tied, "the tie mode emits equal times at consecutive versions");
}

#[test]
fn v11_ties_at_n1_are_inert() {
    let plain = protocol::run(&ProtoConfig::new(1, 3));
    let tied = protocol::run(&ProtoConfig::new(1, 3).with_ties());
    assert_eq!(plain.plan, tied.plan, "ties draw nothing at N = 1");
    assert_eq!(plain.history, tied.history);
}

#[test]
fn at_n_above_1_some_frame_lands_after_a_later_version_of_another_stream() {
    let inverted = (1..=16).any(|seed| {
        let run = protocol::run(&ProtoConfig::new(4, seed));
        checked(&run, &format!("N = 4, seed {seed}"));
        run.history.log.iter().any(|record| record.coordinates().unwrap().offset < 0)
    });
    assert!(inverted, "streams land in arrival order, so some frame carries a negative offset");
}

#[test]
fn a_failing_plan_shrinks_and_still_fails() {
    let bugs = ProtoBugs { regress_times: true, ..ProtoBugs::NONE };
    let config = ProtoConfig { tail: 8, ..ProtoConfig::new(2, 11).with_items(6).with_bugs(bugs) };
    let failing = protocol::run(&config);
    let (violation, reduced) = protocol::shrink(&config, &failing).expect("falling times break V11");
    assert_eq!(violation.law, "V11");
    assert!(reduced.len() <= failing.plan.len());
    assert_eq!(protocol::replay(&config, &reduced).check().unwrap_err().law, "V11", "the shrunk plan still breaks V11");
}

#[test]
fn mutation_control_v11_times_that_fall_with_versions_are_caught() {
    let bugs = ProtoBugs { regress_times: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v11_time, |seed| ProtoConfig::new(1, seed).with_bugs(bugs), 8));
    assert!(some_seed_breaks(laws::v11_time, |seed| ProtoConfig::new(4, seed).with_bugs(bugs), 8));
}

#[test]
fn mutation_control_v9_a_database_that_accepts_an_append_after_its_fence_is_caught() {
    let bugs = ProtoBugs { skip_storage_fence: true, ..ProtoBugs::NONE };
    let faults = ProtoFaults { pause: 6, kill: 6, drop_reply: 3, ..ProtoFaults::NONE };
    assert!(some_seed_breaks(laws::v9_epochs, |seed| ProtoConfig::new(4, seed).with_faults(faults).with_bugs(bugs), 256));
}

#[test]
fn mutation_control_v2_granting_before_arrival_is_caught() {
    let bugs = ProtoBugs { prefetch_grants: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v2_strict_serializability, |seed| ProtoConfig::new(4, seed).with_bugs(bugs), 96));
}

#[test]
fn mutation_control_v7_a_frame_kept_over_a_home_xact_above_the_installed_end_is_caught() {
    let bugs = ProtoBugs { keep_dependent_frame: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v7_xact_atomic, |seed| ProtoConfig::new(4, seed).home_crashes().with_cross(500).with_bugs(bugs), 384));
}

#[test]
fn mutation_control_v9_a_frame_kept_over_a_home_xact_above_the_installed_end_is_caught() {
    let bugs = ProtoBugs { keep_dependent_frame: true, ..ProtoBugs::NONE };
    assert!(some_seed_breaks(laws::v9_failover, |seed| ProtoConfig::new(4, seed).home_crashes().with_cross(500).with_bugs(bugs), 384));
}

#[test]
fn without_the_defect_a_frame_over_a_voided_home_xact_is_dropped_and_re_resolved() {
    for seed in 1..=96 {
        let run = protocol::run(&ProtoConfig::new(4, seed).home_crashes().with_cross(500));
        checked(&run, &format!("seed {seed}"));
    }
}

#[test]
fn v7_flags_a_frame_kept_over_a_voided_xact_on_a_hand_built_history() {
    use super::history::{Dependent, LogRecord};
    use logkeeper_contract::Lsn;
    use rtdb_value::coord::Version;
    let void = Body::Copy { shard: ShardId(1), epoch: 1, home_epoch: 1, kind: CopyOf::Void };
    let lsn = Lsn(1);
    let header = LogRecord::header_for(lsn, Version(4), &void).unwrap();
    let kept = History {
        shards: 2,
        log: vec![LogRecord { lsn, header, body: void, step: 3 }],
        dependents: vec![Dependent { shard: ShardId(1), version: Version(6), coordinator: ShardId::HOME, on: Version(4), step: 5 }],
        ..History::default()
    };
    assert_eq!(laws::v7_xact_atomic(&kept).unwrap_err().law, "V7'", "a frame resolved over a Void copy is not kept");
    let clean = History { dependents: Vec::new(), ..kept };
    laws::v7_xact_atomic(&clean).expect("with no frame over it, a Void copy alone holds");
}
