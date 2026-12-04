use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use rtdb_simulation::{
    clock::{ClockReading, VirtualClock},
    fault::{ArmedFault, EffectOccurrence, FaultInstance, FaultTransition, PhaseMarker},
    plan::{FaultClasses, PlanTargets, TargetError, component_seed},
    replay::{Failure, reduce_failure},
};
use rtdb_types::Timestamp;
use tokio::time::Instant;

#[cfg(feature = "dst")]
#[path = "cell/tape.rs"]
mod tape;

#[cfg(feature = "dst")]
#[path = "cell/registers.rs"]
mod registers;

#[cfg(feature = "dst")]
#[path = "cell/durable_keepers.rs"]
mod durable_keepers;

#[cfg(feature = "dst")]
#[test]
fn cell_copies_match_the_segment_and_record_at_each_acknowledged_position() {
    use bytes::Bytes;
    use rtdb_logkeeper::log::{KeeperId, Lsn, Record, SegmentId};
    use rtdb_simulation::keepers::{KeeperCopy, KeeperMedia, RecordCopies, acknowledged_copies};

    let segment = SegmentId(71);
    let first = Record::masking(Bytes::from_static(b"first"));
    let second = Record::plain(Bytes::from_static(b"second"));
    let tail = Record::plain(Bytes::from_static(b"unacknowledged"));
    let submitted = [first.clone(), second.clone(), tail.clone()];

    let stopped = KeeperMedia::new(KeeperId(1), "a");
    stopped.synced_records(segment, vec![(Lsn(12), first.clone()), (Lsn(14), tail)]);
    let running = KeeperMedia::new(KeeperId(2), "b");
    running.synced_records(
        segment,
        vec![(Lsn(12), second.clone()), (Lsn(13), second.clone())],
    );
    running.synced_records(SegmentId(72), vec![(Lsn(12), first.clone())]);
    let replacement = KeeperMedia::new(KeeperId(3), "c");
    replacement.synced_records(
        segment,
        vec![(Lsn(12), Record::plain(first.bytes)), (Lsn(13), second)],
    );

    let read = || {
        acknowledged_copies(
            [&replacement, &running, &stopped],
            segment,
            Lsn(12),
            Lsn(13),
            &submitted,
        )
    };
    let mut expected = vec![
        RecordCopies {
            position: Lsn(12),
            members: vec![KeeperCopy {
                keeper: KeeperId(1),
                zone: "a".into(),
            }],
        },
        RecordCopies {
            position: Lsn(13),
            members: vec![
                KeeperCopy {
                    keeper: KeeperId(2),
                    zone: "b".into(),
                },
                KeeperCopy {
                    keeper: KeeperId(3),
                    zone: "c".into(),
                },
            ],
        },
    ];
    assert_eq!(read(), expected);

    stopped.erase();
    running.synced_records(segment, Vec::new());
    expected[0].members.clear();
    expected[1].members.remove(0);
    assert_eq!(read(), expected);
}

#[test]
fn cell_plan_uses_one_phase_for_each_pair_and_cycles_gating_targets() {
    let targets = PlanTargets::from_registry(concat!(
        "rtdb-cell-targets-v1\n",
        "cell\ttakeover\tFC-CRASH\n",
        "pair\tsteady\tFC-NET\tFC-OBJ\n",
        "red\ttakeover\tFC-ROUTE\n",
    ))
    .unwrap();

    assert_eq!(targets.for_seed(0).phase(), "takeover");
    assert_eq!(
        targets.for_seed(1).classes(),
        &FaultClasses::Pair {
            first: "FC-NET".into(),
            second: "FC-OBJ".into(),
        }
    );
    assert_eq!(targets.for_seed(1).phase(), "steady");
    assert_eq!(targets.for_seed(u64::MAX), targets.for_seed(1));
    assert_eq!(
        targets.red()[0].classes(),
        &FaultClasses::Single("FC-ROUTE".into())
    );
}

#[test]
fn cell_plan_rejects_reversals_of_existing_pairs() {
    let error = PlanTargets::from_registry(concat!(
        "rtdb-cell-targets-v1\n",
        "pair\tsteady\tFC-NET\tFC-OBJ\n",
        "pair\tsteady\tFC-OBJ\tFC-NET\n",
    ))
    .unwrap_err();
    assert_eq!(error, TargetError::Duplicate { line: 3 });
}

#[test]
fn cell_plan_accepts_zone_loss_followed_by_one_keeper_loss() {
    let targets = PlanTargets::from_registry(concat!(
        "rtdb-cell-targets-v1\n",
        "cell\tsteady\tFC-ZONE+1\n",
    ))
    .unwrap();

    assert_eq!(
        targets.for_seed(0).classes(),
        &FaultClasses::Single("FC-ZONE+1".into())
    );
}

#[test]
fn cell_plan_component_seeds_are_independent_of_component_order() {
    let node = component_seed(27, 8);
    let keeper = component_seed(27, 6);
    assert_ne!(keeper, node);
    assert_eq!(component_seed(27, 6), keeper);
    assert_eq!(component_seed(27, 8), node);
}

#[test]
fn cell_clock_wall_steps_preserve_monotonic_time() {
    let boot = Instant::now();
    let rate = NonZeroU32::new(1_001_000).unwrap();
    let clock = VirtualClock::new(boot, Timestamp(90_000), rate, 13);
    let elapsed = boot + Duration::from_secs(2);

    assert_eq!(
        clock.sample_at(elapsed),
        ClockReading {
            wall: Timestamp(2_092_013),
            monotonic_micros: 2_002_000,
        }
    );
    clock.set_wall_offset(-17);
    assert_eq!(
        clock.sample_at(elapsed),
        ClockReading {
            wall: Timestamp(2_091_983),
            monotonic_micros: 2_002_000,
        }
    );

    let restarted = VirtualClock::new(elapsed, Timestamp(2_090_000), rate, 0);
    assert_eq!(restarted.sample_at(elapsed).monotonic_micros, 0);
}

#[test]
fn cell_clock_keeps_submicrosecond_query_time_before_the_unix_epoch() {
    let boot = Instant::now();
    let clock = VirtualClock::new(boot, Timestamp(-1), NonZeroU32::new(1_000_000).unwrap(), 0);
    let sampled = boot + Duration::from_nanos(500);

    assert_eq!(clock.sample_at(sampled).wall, Timestamp(-1));
    assert_eq!(clock.query_at(sampled).seconds(), -1);
    assert_eq!(clock.query_at(sampled).nanos(), 999_999_500);
}

#[test]
fn cell_reducer_preserves_the_original_first_oracle_and_operations() {
    let original = Failure {
        oracle: "O-Serving".into(),
        operations: vec!["node-1/stop#1".into()],
    };
    let reduced = reduce_failure(
        vec!["probe", "original-stop", "partition", "retry"],
        &original,
        |steps| {
            let has = |step| steps.contains(&step);
            Ok::<_, std::convert::Infallible>(Some(Failure {
                oracle: if has("partition") {
                    "O-Serving"
                } else {
                    "O-Progress"
                }
                .into(),
                operations: vec![
                    if has("original-stop") {
                        "node-1/stop#1"
                    } else {
                        "node-1/stop#2"
                    }
                    .into(),
                ],
            }))
        },
    )
    .unwrap();

    assert_eq!(reduced, ["original-stop", "partition"]);
}

#[test]
fn cell_fault_fires_only_at_the_named_effect_and_heals_in_a_later_phase() {
    let fault = FaultInstance {
        id: 8,
        class: "FC-NET".into(),
        target_kind: "link".into(),
        target_id: "node-0/keeper-1".into(),
    };
    let bound_effect = EffectOccurrence {
        endpoint: fault.target_id.clone(),
        operation: "log.append.reply".into(),
        occurrence: NonZeroU64::new(2).unwrap(),
    };
    let earlier_effect = EffectOccurrence {
        occurrence: NonZeroU64::new(1).unwrap(),
        ..bound_effect.clone()
    };
    let arm_phase = PhaseMarker {
        sequence: NonZeroU64::new(1).unwrap(),
        name: "takeover".into(),
    };
    let repeated_phase = PhaseMarker {
        sequence: NonZeroU64::new(12).unwrap(),
        name: arm_phase.name.clone(),
    };
    let (armed, record) = ArmedFault::arm(fault.clone(), arm_phase.clone(), bound_effect.clone());
    assert_eq!(record.transition(), &FaultTransition::Armed);
    let cause = NonZeroU64::new(19).unwrap();
    let armed = armed
        .observe_firing(&arm_phase, &earlier_effect, cause)
        .unwrap_err();
    let armed = armed
        .observe_firing(&repeated_phase, &bound_effect, cause)
        .unwrap_err();
    let (fired, record) = armed
        .observe_firing(&arm_phase, &bound_effect, cause)
        .unwrap();
    assert_eq!(record.transition(), &FaultTransition::Fired(cause));
    assert_eq!(record.fault(), &fault);

    let restored_phase = PhaseMarker {
        sequence: NonZeroU64::new(23).unwrap(),
        name: "steady".into(),
    };
    let restore = NonZeroU64::new(29).unwrap();
    let fired = fired.observe_healing(&restored_phase, cause).unwrap_err();
    let healed = fired.observe_healing(&restored_phase, restore).unwrap();
    assert_eq!(healed.fault(), &fault);
    assert_eq!(healed.phase(), "steady");
    assert_eq!(healed.transition(), &FaultTransition::Healed(restore));
}
