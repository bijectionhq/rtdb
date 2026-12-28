use rtdb_fold_core::temporal::{HistoryResolver, Rectangle, ResolvedImage, resolve_ordered, visibility};
use {rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid}, rtdb_value::{time::{Interval, TemporalBounds}, timestamp::Timestamp}, rtdb_budget::memory::MemoryBudget};
use std::sync::Arc;

struct Seeded(u64);
impl Seeded {
    fn below(&mut self, bound: i64) -> i64 { self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); ((self.0 >> 33) % bound as u64) as i64 }
}

/// A history of a few entities, IID ascending and system time descending, with puts, deletes and erases over overlapping valid times, some sharing a system time.
fn history(random: &mut Seeded) -> Vec<EventHeader> {
    let mut events = Vec::new();
    for iid in 0..1 + random.below(3) {
        let mut system = 100;
        for _ in 0..1 + random.below(12) {
            system -= random.below(3);
            let lower = random.below(40);
            let upper = if random.below(5) == 0 { i64::MAX } else { lower + 1 + random.below(30) };
            let op = match random.below(20) { 0 => EventOp::Erase, 1..=4 => EventOp::Delete, _ => EventOp::Put };
            events.push(EventHeader { position: None, commit_position: 0, iid: Iid([iid as u8; 16]), system_from: Timestamp(system), valid_time: Interval::from_micros(lower, upper).unwrap(), op });
        }
    }
    events
}

fn bounds(random: &mut Seeded) -> TemporalBounds {
    let mut dimension = |span: i64| {
        let lower = random.below(span);
        let upper = match random.below(3) { 0 => lower + 1, 1 => lower + 1 + random.below(span), _ => i64::MAX };
        Interval::from_micros(lower, upper).unwrap()
    };
    TemporalBounds { valid_time: dimension(60), system_time: dimension(110) }
}

#[test]
fn the_production_resolver_agrees_with_the_reference_trace() {
    let input = std::env::var_os("RTDB_TEMPORAL_TRACE")
        .map(|path| std::fs::read_to_string(path).unwrap())
        .unwrap_or_else(|| include_str!("../../../../verification/traces/temporal.tsv").to_string());
    assert!(input.starts_with("temporal-v2\n"));
    replay_kernel_fixture(&input);
}

fn replay_kernel_fixture(input: &str) {
    use rtdb_fold_core::temporal::{basis::Basis, repr::PointCell};
    use std::{cmp::Reverse, collections::BTreeSet, ops::ControlFlow};

    let number = |value: &str| value.parse::<i64>().unwrap();
    let time = |value: &str| Timestamp(number(value));
    let iid = |value: &str| Iid([u8::try_from(number(value)).unwrap(); 16]);
    let span = |from: &str, to: &str| Interval::new(time(from), time(to)).unwrap();

    let mut name = "";
    let mut events = Vec::new();
    let mut batch = Timestamp::MIN;
    let mut read = None;
    let mut expected = Vec::new();
    let mut traces = 0;
    let mut point_traces = 0;
    let mut range_traces = 0;
    let memory = MemoryBudget::new(1 << 20);

    for line in input.lines().skip(1) {
        let fields: Vec<_> = line.split('\t').collect();
        let event = |ordinal, key, valid_time, op| EventHeader {
            position: None,
            commit_position: u32::try_from(number(ordinal)).unwrap(),
            iid: iid(key),
            system_from: batch,
            valid_time,
            op,
        };
        match fields.as_slice() {
            ["case", label] => {
                events.clear();
                expected.clear();
                name = label;
            }
            ["batch", system_time] => batch = time(system_time),
            ["put", ordinal, key, lo, hi, value] => {
                events.push((
                    event(ordinal, key, span(lo, hi), EventOp::Put),
                    Some(number(value)),
                ));
            }
            ["delete", ordinal, key, lo, hi] => {
                events.push((event(ordinal, key, span(lo, hi), EventOp::Delete), None));
            }
            ["erase", ordinal, key] => {
                events.push((event(ordinal, key, Interval::ALL, EventOp::Erase), None));
            }
            [
                kind @ ("range" | "point"),
                cut,
                seen,
                cap,
                key,
                vlo,
                vhi,
                slo,
                shi,
                clamp,
            ] => {
                let basis = Basis::new(time(cut), time(seen), time(cap)).unwrap();
                let bounds = TemporalBounds {
                    valid_time: span(vlo, vhi),
                    system_time: span(slo, shi),
                };
                assert!(
                    read.replace((basis, bounds, iid(key), *clamp == "1"))
                        .is_none()
                );
                point_traces += usize::from(*kind == "point");
                range_traces += usize::from(*kind == "range");
            }
            [
                "expect-row",
                key,
                commit,
                ordinal,
                value,
                vlo,
                vhi,
                slo,
                shi,
            ] => {
                expected.push((
                    iid(key),
                    time(commit),
                    u32::try_from(number(ordinal)).unwrap(),
                    number(value),
                    span(vlo, vhi),
                    span(slo, shi),
                ));
            }
            ["time", ..] => assert!(read.is_none()),
            ["end"] => {
                let (basis, bounds, target, clamp) = read.take().unwrap();
                let mut resolver =
                    HistoryResolver::new_with_basis(bounds, clamp, Arc::clone(&memory), basis)
                        .unwrap();
                events.sort_by_key(|(event, _)| {
                    (
                        event.iid,
                        Reverse(event.system_from),
                        Reverse(event.commit_position),
                    )
                });
                let mut actual = Vec::new();
                let result = events
                    .iter()
                    .filter(|(event, _)| event.iid == target)
                    .try_for_each(|(event, payload)| {
                        resolver.resolve_fragments(event, |valid, system| {
                            actual.push((
                                event.iid,
                                event.system_from,
                                event.commit_position,
                                payload.unwrap(),
                                valid,
                                system,
                            ));
                            Ok(())
                        })
                    });
                result.unwrap();
                assert_eq!(actual, expected, "{name}");
                let admitted = events.iter().filter(|(event, _)| {
                    event.iid == target
                        && (if event.op == EventOp::Erase { basis.seen() } else { basis.cut() })
                            .is_some_and(|bound| event.system_from <= bound)
                });
                if let Some(mut point) = PointCell::new_with_basis(bounds, clamp, basis).unwrap() {
                    let actual = events.iter().filter(|(event, _)| event.iid == target).find_map(|(event, payload)| {
                        match point.resolve(*event).unwrap() {
                            ControlFlow::Continue(()) => None,
                            ControlFlow::Break(None) => Some(None),
                            ControlFlow::Break(Some(fragment)) => Some(Some((
                                event.iid, event.system_from, event.commit_position, payload.unwrap(),
                                fragment.valid_time, fragment.system_time,
                            ))),
                        }
                    }).flatten();
                    assert_eq!(actual.as_slice(), expected.as_slice(), "point cell, {name}");
                }
                let identity = |event: &EventHeader| (event.iid, event.system_from, event.commit_position);
                let rectangles = visibility(admitted.map(|(event, _)| (event, identity(event)))).unwrap();
                let matching: BTreeSet<_> = rectangles.into_iter().filter(|(_, row)| row.meets(bounds))
                    .map(|(source, _)| source).collect();
                let membership: BTreeSet<_> = expected.iter().map(|row| (row.0, row.1, row.2)).collect();
                assert_eq!(matching, membership, "rectangles, {name}");
                traces += 1;
            }
            _ => panic!("{name}: malformed trace row {line}"),
        }
    }
    assert!(read.is_none());
    assert_eq!(traces, point_traces + range_traces);
    assert!(point_traces >= 4_096 && range_traces >= 1_024);
}

#[test]
fn exact_point_cell_masks_erasure_between_cut_and_admission_head() {
    use rtdb_fold_core::temporal::{basis::Basis, repr::PointCell};
    use std::ops::ControlFlow;

    let bounds = TemporalBounds {
        valid_time: Interval::at(Timestamp(42)).unwrap(),
        system_time: Interval::at(Timestamp(10)).unwrap(),
    };
    let erase = EventHeader {
        position: None,
        commit_position: 0,
        iid: Iid([1; 16]),
        system_from: Timestamp(12),
        valid_time: Interval::ALL,
        op: EventOp::Erase,
    };
    let basis = Basis::new(Timestamp(10), Timestamp(12), bounds.system_time.upper()).unwrap();
    let mut admitted = PointCell::new_with_basis(bounds, false, basis)
        .unwrap()
        .unwrap();
    assert!(matches!(admitted.resolve(erase).unwrap(), ControlFlow::Break(None)));

    let held = Basis::new(Timestamp(10), Timestamp(10), bounds.system_time.upper()).unwrap();
    let mut held = PointCell::new_with_basis(bounds, false, held)
        .unwrap()
        .unwrap();
    assert!(matches!(
        held.resolve(erase).unwrap(),
        ControlFlow::Continue(())
    ));
    let original = EventHeader {
        system_from: Timestamp(10),
        op: EventOp::Put,
        ..erase
    };
    assert!(matches!(
        held.resolve(original).unwrap(),
        ControlFlow::Break(Some(_))
    ));
}

#[test]
fn recency_at_cut_keeps_history_visible_to_a_read_with_a_later_clock() {
    use rtdb_fold_core::temporal::{Resolver, basis::{Basis, Selector, query_clock, window}, resolve_ordered_at_basis};

    let old = EventHeader {
        position: None,
        commit_position: 0,
        iid: Iid([1; 16]),
        system_from: Timestamp(10),
        valid_time: Interval::ALL,
        op: EventOp::Put,
    };
    let new = EventHeader {
        system_from: Timestamp(20),
        ..old
    };
    let memory = MemoryBudget::new(1 << 20);
    let mut compaction = Resolver::new(None, Arc::clone(&memory));
    compaction.visit(&new, |_| Ok(())).unwrap();
    let recency = compaction
        .visit(&old, |polygon| Ok(polygon.recency()))
        .unwrap()
        .unwrap();
    assert_eq!(recency, new.system_from);

    let cut = old.system_from;
    let now = Timestamp(25);
    let clock = query_clock(now, cut);
    let bounds = window(cut, clock, Selector::At(now), Selector::Default).unwrap();
    assert_eq!(bounds.system_time, Interval::at(cut).unwrap());
    assert_eq!(bounds.valid_time, Interval::at(now).unwrap());
    assert!(bounds.valid_time.lower().min(bounds.system_time.lower()) < recency);

    let basis = Basis::new(cut, new.system_from, bounds.system_time.upper()).unwrap();
    let rows =
        resolve_ordered_at_basis([(&new, "new"), (&old, "old")], bounds, true, memory, basis)
            .unwrap();
    let [row] = rows.as_slice() else {
        panic!("expected one winner at the earlier cut");
    };
    assert_eq!(row.source, "old");
    assert_eq!(row.valid_time, bounds.valid_time);
}

#[test]
fn an_erase_of_a_later_iid_masks_that_iid_and_keeps_the_others() {
    use rtdb_fold_core::temporal::{basis::Basis, resolve_ordered_at_basis};

    let memory = MemoryBudget::new(1 << 20);
    let bounds = TemporalBounds {
        valid_time: Interval::ALL,
        system_time: Interval::from_micros(10, 11).unwrap(),
    };
    let first = EventHeader {
        iid: Iid([1; 16]),
        system_from: Timestamp(10),
        position: None,
        commit_position: 0,
        valid_time: Interval::ALL,
        op: EventOp::Put,
    };
    let erase = EventHeader {
        iid: Iid([2; 16]),
        system_from: Timestamp(15),
        op: EventOp::Erase,
        ..first
    };
    let basis = Basis::new(Timestamp(10), Timestamp(15), Timestamp(11)).unwrap();
    let rows = resolve_ordered_at_basis([(&first, 1), (&erase, 2)], bounds, false, memory, basis).unwrap();
    let [row] = rows.as_slice() else { panic!("only the unerased iid answers") };
    assert_eq!(row.source, 1);
}

#[test]
fn redaction_refuses_only_where_the_original_assertion_wins() {
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let old = EventHeader { position: None,
        iid: Iid([1; 16]),
        system_from: Timestamp(10),
        commit_position: 1,
        valid_time: span(0, 100),
        op: EventOp::Put,
    };
    let redacted = EventHeader { position: None,
        system_from: Timestamp(20),
        valid_time: span(20, 80),
        op: EventOp::Redacted,
        ..old
    };
    let newer = EventHeader { position: None,
        system_from: Timestamp(30),
        valid_time: span(40, 60),
        ..old
    };
    let memory = MemoryBudget::new(1 << 20);
    for (valid, system, expected) in [
        (40, 19, Some(10)),
        (19, 20, Some(10)),
        (20, 20, None),
        (50, 29, None),
        (50, 30, Some(30)),
        (59, 30, Some(30)),
        (60, 30, None),
        (80, 30, Some(10)),
    ] {
        let bounds = TemporalBounds { valid_time: span(valid, valid + 1), system_time: span(system, system + 1) };
        for mut resolver in [HistoryResolver::new(bounds, true), HistoryResolver::new_in(bounds, true, Arc::clone(&memory))] {
            let actual = [&newer, &redacted, &old].into_iter().try_fold(Vec::new(), |mut visible, header| {
                visible.extend(resolver.resolve(header, header.system_from.0)?.into_iter().map(|row| row.source));
                Ok::<_, rtdb_value::error::Anomaly>(visible)
            });
            match expected {
                Some(value) => assert_eq!(actual.unwrap(), [value]),
                None => assert_eq!(actual.unwrap_err().code.name, "rtdb.temporal/erased-assertion"),
            }
        }
    }
}

#[test]
fn window_keeps_erased_retracted_and_readable_winners_at_their_positions() {
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let old = EventHeader { position: None,
        iid: Iid([1; 16]), system_from: Timestamp(10), commit_position: 1,
        valid_time: span(0, 100), op: EventOp::Put,
    };
    let erased = EventHeader { position: None,
        system_from: Timestamp(20), commit_position: 2,
        valid_time: span(20, 80), op: EventOp::Redacted, ..old
    };
    let retraction = EventHeader { position: None,
        commit_position: 3, valid_time: span(40, 60), op: EventOp::Delete, ..erased
    };
    let bounds = TemporalBounds { valid_time: span(10, 90), system_time: span(20, 21) };
    let memory = MemoryBudget::new(1 << 20);
    for mut resolver in [HistoryResolver::new(bounds, true), HistoryResolver::new_in(bounds, true, Arc::clone(&memory))] {
        let mut actual = Vec::new();
        for header in [retraction, erased, old] {
            resolver.visit_winners(&header, |image, fragment| {
                actual.push((header.commit_position, image, fragment.valid_time));
                Ok(())
            }).unwrap();
        }
        assert_eq!(actual, [
            (3, ResolvedImage::Absent, span(40, 60)),
            (2, ResolvedImage::Erased, span(20, 40)),
            (2, ResolvedImage::Erased, span(60, 80)),
            (1, ResolvedImage::Value, span(10, 20)),
            (1, ResolvedImage::Value, span(80, 90)),
        ]);
    }
}

#[test]
fn point_system_coverage_preserves_gap_endpoints_and_winner_order() {
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let events = [
        (1, 60, -5, 19, EventOp::Put),
        (1, 50, 9, 12, EventOp::Put),
        (1, 49, 2, 5, EventOp::Delete),
        (1, 48, 5, 10, EventOp::Redacted),
        (1, 48, 16, i64::MAX, EventOp::Put),
        (1, 47, 1, 18, EventOp::Put),
        (1, 46, 0, 0, EventOp::Put),
        (1, 45, -5, 19, EventOp::Erase),
        (1, 44, -5, 19, EventOp::Put),
        (2, 60, -5, 19, EventOp::Erase),
        (2, 20, -5, 19, EventOp::Put),
        (3, 41, -5, 19, EventOp::Put),
    ].map(|(iid, system, from, to, op)| EventHeader {
        position: None, commit_position: 0, iid: Iid([iid; 16]), system_from: Timestamp(system), valid_time: span(from, to), op,
    });
    for valid_time in [Interval::ALL, span(3, 17), span(10, 11)] {
        for clamp in [false, true] {
            let bounds = TemporalBounds { valid_time, system_time: span(50, 51) };
            let run = |mut resolver: HistoryResolver| {
                let mut output = Vec::new();
                for (ordinal, header) in events.iter().enumerate() {
                    resolver.visit_winners(header, |image, rectangle| {
                        output.push((ordinal, image, rectangle));
                        Ok(())
                    }).unwrap();
                }
                output
            };
            let expected = run(HistoryResolver::new(bounds, clamp));
            let memory = MemoryBudget::new(4096);
            assert_eq!(run(HistoryResolver::new_in(bounds, clamp, Arc::clone(&memory))), expected);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn point_system_coverage_refuses_an_unfunded_gap_before_emitting_or_advancing() {
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: span(10, 11) };
    let memory = MemoryBudget::new(0);
    let mut resolver = HistoryResolver::new_in(bounds, false, Arc::clone(&memory));
    let start = EventHeader {
        position: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: span(0, 1), op: EventOp::Put,
    };
    assert_eq!(resolver.resolve(&start, ()).unwrap().len(), 1);
    let disjoint = EventHeader { system_from: Timestamp(8), valid_time: span(3, 4), ..start };
    let error = resolver.visit_winners(&disjoint, |_, _| panic!("Unfunded coverage cannot emit")).unwrap_err();
    assert!(error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)));
    let adjoining = EventHeader { system_from: Timestamp(9), valid_time: span(1, 2), ..start };
    assert_eq!(resolver.resolve(&adjoining, ()).unwrap()[0].valid_time, span(1, 2));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn point_system_coverage_consumes_the_whole_event_when_visiting_a_gap_fails() {
    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: span(10, 11) };
    let mut resolver = HistoryResolver::new_in(bounds, false, MemoryBudget::new(0));
    let middle = EventHeader {
        position: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: span(2, 4), op: EventOp::Put,
    };
    assert_eq!(resolver.resolve(&middle, ()).unwrap().len(), 1);
    let across = EventHeader { system_from: Timestamp(9), valid_time: span(0, 6), ..middle };
    let error = resolver.visit_winners(&across, |_, first| {
        assert_eq!(first.valid_time, span(0, 2));
        Err(rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("test/visit", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Stop after the first gap"))
    }).unwrap_err();
    assert_eq!(error.code.name, "test/visit");
    let older = EventHeader { system_from: Timestamp(8), valid_time: span(4, 6), ..middle };
    assert!(resolver.resolve(&older, ()).unwrap().is_empty());
}

#[test]
fn a_scan_at_any_bounds_sees_exactly_the_events_whose_rectangles_meet_them() {
    let mut random = Seeded(17);
    for case in 0..3_000 {
        let events = history(&mut random);
        let sources: Vec<_> = events.iter().enumerate().map(|(index, header)| (header, index)).collect();
        let rectangles = visibility(sources.iter().copied()).unwrap();
        for _ in 0..8 {
            let bounds = bounds(&mut random);
            let scanned: std::collections::BTreeSet<usize> = resolve_ordered(sources.iter().copied(), bounds, false).unwrap().into_iter().map(|row| row.source).collect();
            let indexed: std::collections::BTreeSet<usize> = rectangles.iter().filter(|(_, rectangle)| rectangle.meets(bounds)).map(|(index, _)| *index).collect();
            assert_eq!(indexed, scanned, "case {case} at {bounds:?} over {events:?}");
        }
    }
}

#[test]
fn at_any_point_each_entity_shows_the_one_event_whose_rectangle_holds_it() {
    let mut random = Seeded(29);
    for case in 0..3_000 {
        let events = history(&mut random);
        let sources: Vec<_> = events.iter().enumerate().map(|(index, header)| (header, index)).collect();
        let rectangles: Vec<(usize, Rectangle)> = visibility(sources.iter().copied()).unwrap();
        for _ in 0..8 {
            let (valid, system) = (random.below(60), random.below(110));
            let point = TemporalBounds { valid_time: Interval::from_micros(valid, valid + 1).unwrap(), system_time: Interval::from_micros(system, system + 1).unwrap() };
            let scanned: Vec<usize> = resolve_ordered(sources.iter().copied(), point, false).unwrap().into_iter().map(|row| row.source).collect();
            let mut indexed: Vec<usize> = rectangles.iter().filter(|(_, rectangle)| rectangle.meets(point)).map(|(index, _)| *index).collect();
            indexed.dedup();
            assert_eq!(indexed, scanned, "case {case} at ({valid}, {system}) over {events:?}");
            for iid in events.iter().map(|header| header.iid) {
                assert!(scanned.iter().filter(|index| events[**index].iid == iid).count() <= 1);
            }
        }
    }
}

#[test]
fn rectangles_never_overlap_within_an_entity() {
    let mut random = Seeded(5);
    for _ in 0..2_000 {
        let events = history(&mut random);
        let rectangles = visibility(events.iter().map(|header| (header, header.iid))).unwrap();
        for (index, (iid, first)) in rectangles.iter().enumerate() {
            for (other, second) in &rectangles[index + 1..] {
                if iid == other { assert!(!(first.valid_time.intersects(second.valid_time) && first.system_time.intersects(second.system_time)), "{first:?} and {second:?} of {events:?}"); }
            }
        }
    }
}

#[test]
fn a_new_admission_masks_the_prior_value_of_a_later_erase() {
    use rtdb_fold_core::temporal::basis::Basis;

    let cut = Timestamp(20);
    let bounds = TemporalBounds {
        valid_time: Interval::ALL,
        system_time: Interval::from_micros(10, 11).unwrap(),
    };
    let basis = Basis::new(cut, Timestamp(30), bounds.system_time.upper()).unwrap();
    let mut resolver =
        HistoryResolver::new_with_basis(bounds, false, MemoryBudget::new(4096), basis).unwrap();
    let erase = EventHeader {
        position: None,
        commit_position: 0,
        iid: Iid([1; 16]),
        system_from: Timestamp(21),
        valid_time: Interval::ALL,
        op: EventOp::Erase,
    };

    let prior = EventHeader { system_from: Timestamp(10), op: EventOp::Put, ..erase };
    resolver.resolve_fragments(&erase, |_, _| panic!("the erasure emits no row")).unwrap();
    resolver.resolve_fragments(&prior, |_, _| panic!("the erased prior value reads absent")).unwrap();
}

#[test]
fn temporal_basis_rejects_repeated_same_time_ordinals() {
    use rtdb_fold_core::temporal::basis::Basis;

    let cut = Timestamp(20);
    let bounds = TemporalBounds {
        valid_time: Interval::ALL,
        system_time: Interval::from_micros(0, 21).unwrap(),
    };
    let basis = Basis::new(cut, cut, bounds.system_time.upper()).unwrap();
    let mut resolver =
        HistoryResolver::new_with_basis(bounds, false, MemoryBudget::new(4096), basis).unwrap();
    let put = EventHeader {
        position: None,
        commit_position: 1,
        iid: Iid([2; 16]),
        system_from: cut,
        valid_time: Interval::ALL,
        op: EventOp::Put,
    };
    resolver.resolve_fragments(&put, |_, _| Ok(())).unwrap();
    let error = resolver
        .resolve_fragments(&put, |_, _| {
            panic!("the repeated coordinate cannot emit a row")
        })
        .unwrap_err();
    assert_eq!(error.code.name, "rtdb.fold-core/unsorted-events");
}

#[test]
fn temporal_basis_orders_same_time_events_by_version_before_ordinal() {
    use rtdb_fold_core::temporal::basis::Basis;
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};

    let cut = Timestamp(20);
    let bounds = TemporalBounds {
        valid_time: Interval::ALL,
        system_time: Interval::from_micros(0, 21).unwrap(),
    };
    let basis = Basis::new(cut, cut, bounds.system_time.upper()).unwrap();
    let ordered = || HistoryResolver::new_with_basis(bounds, false, MemoryBudget::new(4096), basis).unwrap();
    let put = |version, ordinal| EventHeader {
        position: Some(EventPosition { transaction: TxId(version), ordinal }),
        commit_position: 0,
        iid: Iid([2; 16]),
        system_from: cut,
        valid_time: Interval::ALL,
        op: EventOp::Put,
    };
    let unpositioned = EventHeader { position: None, commit_position: u32::MAX, ..put(1, 0) };
    for (newer, older) in [
        (put(2, 1), put(1, 1)),
        (put(2, 0), put(1, u64::MAX)),
        (put(2, 2), put(2, 1)),
        (put(i64::MIN, 0), unpositioned),
        (put(0, 0), put(-1, u64::MAX)),
    ] {
        assert!(newer.precedence() > older.precedence());
        let mut resolver = ordered();
        resolver.resolve_fragments(&newer, |_, _| Ok(())).unwrap();
        resolver.resolve_fragments(&older, |_, _| Ok(())).unwrap();

        let mut reversed = ordered();
        reversed.resolve_fragments(&older, |_, _| Ok(())).unwrap();
        assert_eq!(reversed.resolve_fragments(&newer, |_, _| Ok(())).unwrap_err().code.name,
            "rtdb.fold-core/unsorted-events");
    }

    let erase = EventHeader { op: EventOp::Erase, ..put(2, 1) };
    let old = put(1, u64::MAX);
    let restored = put(2, 2);
    for system_time in [Interval::from_micros(20, 21).unwrap(), bounds.system_time] {
        let read = |events: &[EventHeader]| {
            rtdb_fold_core::temporal::resolve_ordered_at_basis(
                events.iter().map(|event| (event, event.position)),
                TemporalBounds { system_time, ..bounds }, false, MemoryBudget::new(1 << 16), basis,
            )
        };
        assert_eq!(read(&[old]).unwrap().as_slice()[0].source, old.position);
        assert!(read(&[erase, old]).unwrap().as_slice().is_empty());
        let rows = read(&[restored, erase, old]).unwrap();
        assert_eq!(rows.as_slice().len(), 1);
        assert_eq!(rows.as_slice()[0].source, restored.position);
        assert!(read(&[restored, erase, erase, old]).is_err());
        assert!(read(&[erase, restored, old]).is_err());
    }

    let mut repeated = ordered();
    repeated.resolve_fragments(&put(2, 1), |_, _| Ok(())).unwrap();
    assert_eq!(repeated.resolve_fragments(&put(2, 1), |_, _| Ok(())).unwrap_err().code.name,
        "rtdb.fold-core/unsorted-events");
}

#[test]
fn a_full_erase_closes_pending_coverage_without_funding_a_ceiling() {
    use rtdb_fold_core::temporal::basis::Basis;

    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let put = EventHeader {
        position: None, commit_position: 2, iid: Iid([1; 16]), system_from: Timestamp(10),
        valid_time: span(2, 8), op: EventOp::Put,
    };
    let erase = EventHeader { commit_position: 1, valid_time: Interval::ALL, op: EventOp::Erase, ..put };
    let old = EventHeader { commit_position: 0, valid_time: Interval::ALL, ..put };
    let basis = Basis::new(Timestamp(10), Timestamp(10), Timestamp(11)).unwrap();
    for system_time in [span(10, 11), span(0, 11)] {
        let bounds = TemporalBounds { valid_time: span(4, 9), system_time };
        let mut resolver = HistoryResolver::new_with_basis(bounds, true, MemoryBudget::new(0), basis).unwrap();
        let rows = resolver.resolve(&put, 2).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].valid_time, span(4, 8));
        assert_eq!(rows[0].system_time, span(10, i64::MAX));
        assert!(resolver.resolve(&erase, 1).unwrap().is_empty());
        assert!(resolver.resolve(&old, 0).unwrap().is_empty());
        assert_eq!(resolver.resolve(&old, 0).unwrap_err().code.name, "rtdb.fold-core/unsorted-events");
        let other = EventHeader { iid: Iid([2; 16]), ..old };
        assert_eq!(resolver.resolve(&other, 3).unwrap()[0].valid_time, bounds.valid_time);
    }
}

#[test]
fn late_duplicate_or_redaction_cannot_return_a_successful_prefix() {
    use rtdb_fold_core::temporal::{basis::Basis, resolve_ordered_at_basis};

    let first = EventHeader {
        position: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(5),
        valid_time: Interval::ALL, op: EventOp::Put,
    };
    let withheld = EventHeader { iid: Iid([2; 16]), op: EventOp::Redacted, ..first };
    let basis = Basis::new(Timestamp(5), Timestamp(5), Timestamp(6)).unwrap();
    for lower in [0, 5] {
        let bounds = TemporalBounds {
            valid_time: Interval::ALL, system_time: Interval::from_micros(lower, 6).unwrap(),
        };
        for (last, code) in [(first, "rtdb.fold-core/unsorted-events"), (withheld, "rtdb.temporal/erased-assertion")] {
            let result = resolve_ordered_at_basis([(&first, 1), (&last, 2)], bounds, false, MemoryBudget::new(4096), basis);
            assert_eq!(result.err().unwrap().code.name, code);
        }
    }
}

#[test]
fn an_unseen_erase_preserves_the_delete_ceiling_and_an_admitted_one_masks_the_put() {
    use rtdb_fold_core::temporal::{basis::Basis, resolve_ordered_at_basis};

    let span = |from, to| Interval::from_micros(from, to).unwrap();
    let put = EventHeader {
        position: None, commit_position: 0, iid: Iid([1; 16]), system_from: Timestamp(3),
        valid_time: span(0, 10), op: EventOp::Put,
    };
    let delete = EventHeader { system_from: Timestamp(7), valid_time: span(2, 6), op: EventOp::Delete, ..put };
    let erase = EventHeader { system_from: Timestamp(12), valid_time: Interval::ALL, op: EventOp::Erase, ..put };
    for lower in [0, 9] {
        let bounds = TemporalBounds { valid_time: span(1, 8), system_time: span(lower, 10) };
        let collect = |seen| {
            let basis = Basis::new(Timestamp(9), Timestamp(seen), Timestamp(10)).unwrap();
            resolve_ordered_at_basis([(&erase, 12), (&delete, 7), (&put, 3)], bounds, true, MemoryBudget::new(8192), basis).unwrap()
        };
        let held = collect(9);
        let actual: Vec<_> = held.as_slice().iter().map(|row| (row.source, row.valid_time, row.system_time)).collect();
        let mut expected = vec![(3, span(1, 2), span(3, i64::MAX))];
        if lower == 0 { expected.push((3, span(2, 6), span(3, 7))); }
        expected.push((3, span(6, 8), span(3, i64::MAX)));
        assert_eq!(actual, expected);
        assert!(collect(12).as_slice().is_empty());
    }
}
