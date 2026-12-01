#![no_main]

use libfuzzer_sys::fuzz_target;
use rtdb_temporal::visibility;
use rtdb_types::{EventHeader, EventOp, Iid, Interval, Timestamp};

fuzz_target!(|input: &[u8]| {
    let events: Vec<_> = input
        .chunks_exact(3)
        .take(24)
        .enumerate()
        .map(|(index, bytes)| {
            let lower = i64::from(bytes[0] % 8);
            let upper = lower + i64::from(bytes[1] % 8) + 1;
            let op = match bytes[2] & 7 {
                0 => EventOp::Erase,
                1..=3 => EventOp::Delete,
                _ => EventOp::Put,
            };
            EventHeader {
                iid: Iid([0; 16]),
                system_from: Timestamp((index / 2) as i64),
                valid_time: Interval::from_micros(lower, upper).unwrap(),
                op,
            }
        })
        .collect();
    let rectangles = visibility(
        events
            .iter()
            .enumerate()
            .rev()
            .map(|(index, event)| (event, index)),
    )
    .unwrap();
    let retained = events
        .iter()
        .rposition(|event| event.op == EventOp::Erase)
        .map_or(0, |index| index + 1);

    for sys in -1..=events.len() as i64 {
        for valid in -1..=15 {
            let (system_time, valid_time) = (Timestamp(sys), Timestamp(valid));
            let want = events
                .iter()
                .enumerate()
                .skip(retained)
                .rev()
                .find(|(_, event)| {
                    event.system_from <= system_time && event.valid_time.contains(valid_time)
                })
                .and_then(|(index, event)| (event.op == EventOp::Put).then_some(index));
            let mut observed = rectangles.iter().filter(|(_, area)| {
                area.valid_time.contains(valid_time) && area.system_time.contains(system_time)
            });
            assert_eq!(observed.next().map(|(index, _)| *index), want);
            assert!(observed.next().is_none());
        }
    }
});
