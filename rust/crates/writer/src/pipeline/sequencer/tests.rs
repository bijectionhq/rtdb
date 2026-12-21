use super::*;
use logkeeper_contract::Lsn;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_tx::system_time::TimeRefusal;

#[test]
fn one_batch_matches_separate_reservations_including_controls_and_time_exhaustion() {
    for offset in [-7, 0, 7] {
        let stream = FrameCoordinates::aligned(offset);
        let mut writer = home(stream.version(Lsn(9)).unwrap());
        let mut next = 10;
        let mut previous = None;
        for (floor, count) in [(0, 1), (-5, 3), (100, 8), (i64::MAX - 2, 4), (0, 2)] {
            next += 1;
            let first = stream.version(Lsn(next)).unwrap();
            let floor = Timestamp(floor);
            let before = writer.last();
            let grants = writer.batch(next, first, previous, floor, count).unwrap();
            assert_eq!(grants.len(), count);
            assert_eq!(writer.batch(next, first, previous, floor, count).unwrap(), grants);
            assert_eq!(writer.last(), before);
            for grant in grants {
                let position = stream.version(Lsn(next)).unwrap();
                let single = writer.grant(position, previous, floor, TimeWindow::OPEN).unwrap();
                assert_eq!(grant, single);
                assert_eq!(grant.frame().position, position);
                assert_eq!(grant.frame().time, Some(grant.time));
                if let Ok(assigned) = grant.time.assigned() {
                    previous = Some(assigned);
                }
                writer.took(position);
                next += 1;
            }
        }
        assert_eq!(previous, Some(Timestamp(i64::MAX - 1)));
    }
}

#[test]
fn the_last_record_needs_no_spare_successor_on_either_line() {
    let seq = home(Version(0));
    for (next, first) in [(u64::MAX - 1, 42), (42, u64::MAX - 1), (u64::MAX - 1, u64::MAX - 1)] {
        let batch = |count| seq.batch(next, Version(first), None, Timestamp(1), count);
        let pair = batch(2).unwrap();
        assert_eq!(pair[1].version, Version(first + 1));
        assert_eq!(batch(3), Err(Fault::Exhausted));
        assert_eq!(seq.last(), Version(0));
    }
}

#[test]
fn an_empty_batch_skips_the_order_guard_and_an_overlap_precedes_exhaustion() {
    let mut seq = home(Version(u64::MAX));
    let first = Version(u64::MAX);
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(1), 0).unwrap(), vec![]);
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(1), 2), Err(Fault::Order));
    assert_eq!(seq.grant(first, None, Timestamp(1), TimeWindow::OPEN), Err(Fault::Order));
    seq.resume(Version(u64::MAX - 1));
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(1), 1).unwrap()[0].version, first);
}

#[test]
fn a_window_judges_the_granted_instant_and_preserves_a_clock_refusal() {
    let seq = home(Version(0));
    let window = TimeWindow { not_before: Some(Timestamp(100)), before: Some(Timestamp(200)) };
    let grant = |last| seq.grant(Version(1), Some(Timestamp(last)), Timestamp(0), window).unwrap();
    assert_eq!(grant(98).fit, WindowFit::Early);
    assert_eq!(grant(99).fit, WindowFit::Inside);
    assert_eq!(grant(199).fit, WindowFit::Late);
    let refused = grant(i64::MAX - 1);
    assert_eq!(refused.time.assigned(), Err(TimeRefusal::Exhausted));
    assert_eq!(refused.fit, WindowFit::Inside);
    assert_eq!(seq.last(), Version(0));
}
