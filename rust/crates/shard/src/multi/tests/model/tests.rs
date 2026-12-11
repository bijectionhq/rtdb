//! The model's own law and placement suite: the placement a `Place` record leaves, the workload's keys and rows, and the
//! laws over hand-built histories (V1, V2, V9 and V11, including the time lookup a feed resumes from). The protocol model's
//! suites are in [`super::protocol_tests`], the runtime's in [`super::runtime_tests`].

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::id::Place;
use rtdb_value::coord::Version;

use super::history::{Ack, Body, CopyOf, History, LogRecord, XactGrant};
use super::laws;
use super::matrix::Topology;
use super::placement::{Owner, Placement, Span, Unit};
use super::rng::Rng;
use super::workload::{Key, Op, Txn, TxnId, tables};

#[test]
fn a_placement_s_spans_cover_the_prefix_space_and_a_split_moves_only_its_span() {
    for shards in [1, 2, 3, 4, 8] {
        let mut rng = Rng::of(3, shards as u64);
        let placement = Placement::random(shards, 5, &mut rng);
        let spans = placement.spans();
        assert_eq!(spans.first().unwrap().0.start, 0);
        assert_eq!(spans.last().unwrap().0.end, None);
        for pair in spans.windows(2) {
            assert_eq!(pair[0].0.end, Some(pair[1].0.start), "the spans are contiguous");
        }
        assert_eq!(placement.shards().len(), shards as usize, "every shard owns a span");
        assert_eq!(placement.owner(Place::Home).shard, ShardId::HOME);
        assert_eq!(placement.epoch(ShardId::HOME), Some(5), "home's places carry the home epoch");
    }
    let mut placement = Placement::single(1);
    let moved = Span { start: 0x4000_0000, end: Some(0x8000_0000) };
    placement.assign(moved, Owner { shard: ShardId(1), epoch: 1 });
    assert_eq!(placement.owner(Place::At([0x40, 0, 0, 0])).shard, ShardId(1));
    assert_eq!(placement.owner(Place::At([0x7f, 0xff, 0xff, 0xff])).shard, ShardId(1));
    assert_eq!(placement.owner(Place::At([0x80, 0, 0, 0])).shard, ShardId::HOME);
    assert_eq!(placement.owner(Place::At([0x3f, 0xff, 0xff, 0xff])).shard, ShardId::HOME);
    assert_eq!(placement.units_of(ShardId(1)), vec![Unit::Span(moved)]);
    assert_eq!(placement.bump(ShardId(1)), Some(2));
    assert_eq!(placement.owner(Place::At([0x50, 0, 0, 0])), Owner { shard: ShardId(1), epoch: 2 });
}

#[test]
fn a_placed_row_s_iid_starts_with_its_place_and_an_undeclared_row_is_at_home() {
    let [settings, orders, lines] = <[_; 3]>::try_from(tables()).unwrap();
    let home = Key::of(&settings, 9, 1);
    assert_eq!(home.place, Place::Home);
    let order = Key::of(&orders, 9, 1);
    let Place::At(prefix) = order.place else { panic!("orders are placed by customer") };
    assert_eq!(&order.iid.0[..4], &prefix[..], "a placed iid is place ‖ entity");
    assert_eq!(Key::of(&orders, 9, 2).place, order.place, "one locality value, one place");
    let line = Key::of(&lines, 9, 1);
    assert!(matches!(line.place, Place::At(_)));
}

#[test]
fn v11_time_lookup_answers_the_last_version_at_or_below_and_a_feed_resumes_above_it() {
    let timed = [(Version(1), 10), (Version(2), 20), (Version(3), 20), (Version(4), 20), (Version(5), 30)];
    assert_eq!(laws::version_at_time(&timed, 9), None);
    assert_eq!(laws::version_at_time(&timed, 10), Some(Version(1)));
    assert_eq!(laws::version_at_time(&timed, 19), Some(Version(1)));
    assert_eq!(laws::version_at_time(&timed, 20), Some(Version(4)), "a tie answers its last version, not its first");
    assert_eq!(laws::version_at_time(&timed, 29), Some(Version(4)));
    assert_eq!(laws::version_at_time(&timed, 31), Some(Version(5)));
    assert_eq!(laws::resume_after_time(&timed, 20), vec![Version(5)], "a feed that saw time 20 saw every version tied at it");
    assert_eq!(laws::resume_after_time(&timed, 19), vec![Version(2), Version(3), Version(4), Version(5)]);
    assert_eq!(laws::resume_after_time(&timed, 9).len(), 5);
}

#[test]
fn v11_accepts_ties_and_refuses_a_fall() {
    let history = |times: [i64; 3]| History {
        log: times.iter().enumerate().map(|(index, &time)| frame(index as u64 + 1, index as u64 + 1, 1, time)).collect(),
        ..History::default()
    };
    laws::v11_time(&history([10, 10, 10])).expect("equal times at consecutive versions are lawful");
    laws::v1_one_line(&history([10, 10, 10])).expect("V1 no longer binds time");
    assert_eq!(laws::v11_time(&history([10, 11, 10])).unwrap_err().law, "V11", "a time may not fall with its version");
}

#[test]
fn v2_flags_a_later_submission_that_took_a_lower_version() {
    let ack = |txn, version, step| Ack { txn: TxnId(txn), version: Version(version), results: Vec::new(), step };
    let history = History {
        submitted: BTreeMap::from([(TxnId(1), 1), (TxnId(2), 5)]),
        acks: vec![ack(1, 10, 3), ack(2, 9, 8)],
        ..History::default()
    };
    assert_eq!(laws::v2_strict_serializability(&history).unwrap_err().law, "V2");
    let overlapping = History {
        submitted: BTreeMap::from([(TxnId(1), 1), (TxnId(2), 2)]),
        acks: vec![ack(1, 10, 3), ack(2, 9, 8)],
        ..History::default()
    };
    laws::v2_strict_serializability(&overlapping).expect("concurrent transactions may take either order");
}

#[test]
fn a_topology_at_n1_draws_no_split_and_places_everything_at_home() {
    let topology = Topology::new(1, 3);
    assert!(topology.is_base_case());
    assert_eq!(topology.splits, 0);
    assert_eq!(topology.placement(1), Placement::single(1));
    assert_eq!(Topology::new(4, 3).splits, super::matrix::SPLITS);
}

/// A transaction frame of `shard` at log position `lsn` and `version`, granted at `time`.
fn frame(lsn: u64, version: u64, shard: u32, time: i64) -> LogRecord {
    let body = Body::Tx {
        shard: ShardId(shard), epoch: 1, home_epoch: 1, time, txn: Txn { id: TxnId(version), anchor: Place::Home, ops: Vec::new() },
    };
    let lsn = Lsn(lsn);
    let header = LogRecord::header_for(lsn, Version(version), &body).unwrap();
    LogRecord { lsn, header, body, step: 0 }
}

#[test]
fn v1_takes_the_streams_in_arrival_order_and_refuses_only_a_stream_s_own_regression() {
    // Shard 1's version 5 lands before shard 2's version 4: arrival order across streams, at a signed offset of −1.
    let arrival = History { log: vec![frame(4, 5, 1, 50), frame(5, 4, 2, 40)], ..History::default() };
    laws::v1_one_line(&arrival).expect("another stream's later version never bounds a frame");
    assert!(arrival.log[1].coordinates().unwrap().offset < 0, "the frame lands above its version");
    let regressed = History { log: vec![frame(4, 5, 1, 50), frame(5, 3, 1, 30)], ..History::default() };
    assert_eq!(laws::v1_one_line(&regressed).unwrap_err().law, "V1", "a stream's own versions only rise");
}

#[test]
fn v1_allows_one_copy_of_the_same_decision_per_participant() {
    let version = Version(4);
    let copy = |lsn, shard| {
        let body = Body::Copy { shard: ShardId(shard), epoch: 1, home_epoch: 1, kind: CopyOf::Xact };
        let header = LogRecord::header_for(lsn, version, &body).unwrap();
        LogRecord { lsn, header, body, step: 0 }
    };
    let mut history = History {
        log: vec![copy(Lsn(5), 1), copy(Lsn(6), 2)],
        xacts: vec![XactGrant {
            version, home_epoch: 1, coordinator: ShardId::HOME, participants: vec![ShardId(1), ShardId(2)], step: 0,
        }],
        ..History::default()
    };
    laws::v1_one_line(&history).unwrap();

    for duplicate in [copy(Lsn(7), 1), copy(Lsn(7), 3), frame(7, version.0, 3, 0)] {
        history.log.push(duplicate);
        assert_eq!(laws::v1_one_line(&history).unwrap_err().law, "V1");
        history.log.pop();
    }
}

#[test]
fn a_history_s_seated_home_epochs_must_rise_and_cover_every_frame() {
    let unsealed = History { log: vec![frame(1, 1, 0, 10)], ..History::default() };
    assert_eq!(laws::v9_epochs(&unsealed).unwrap_err().law, "V9", "no home epoch is current before a seal");
    let seated = History { seals: vec![(Lsn(1), 1)], ..unsealed.clone() };
    laws::v9_epochs(&seated).expect("home's frame under the home epoch seated at its position");
    let lowered = History { seals: vec![(Lsn(1), 2), (Lsn(1), 1)], ..unsealed };
    assert_eq!(laws::v9_epochs(&lowered).unwrap_err().law, "V9", "a later seat must raise the home epoch");
}

#[test]
fn a_toggle_puts_an_absent_row_and_deletes_a_present_one() {
    let [settings, ..] = <[_; 3]>::try_from(tables()).unwrap();
    let key = Key::of(&settings, 1, 1);
    let txn = Txn { id: TxnId(0), anchor: key.place, ops: vec![Op::Toggle { key }] };
    let mut rows = BTreeMap::new();
    assert_eq!(super::workload::execute(&txn, &mut rows), vec![Some(1)]);
    assert_eq!(rows.get(&key), Some(&1));
    assert_eq!(super::workload::execute(&txn, &mut rows), vec![Some(0)]);
    assert!(rows.is_empty());
}
