use super::*;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_tx::system_time::TimeRefusal;

#[test]
fn both_batch_passes_match_separate_reservations_including_controls() {
    for offset in [-7, 0, 7] {
        let stream = FrameCoordinates::aligned(offset);
        let mut writer = home(stream.version(Lsn(9)).unwrap());
        let mut next = 10;
        let mut previous = None;
        for (floor, count) in [(0, 1), (-5, 3), (100, 8), (i64::MAX - 2, 2)] {
            next += 1;
            let first = stream.version(Lsn(next)).unwrap();
            let floor = Timestamp(floor);
            let before = writer.last();
            let grants = writer.batch(next, first, previous, floor, count).unwrap();
            let prepared: Vec<_> = grants.collect();
            assert_eq!(prepared.len(), count);
            assert_eq!(writer.last(), before);
            let mut staged = grants;
            for (grant, key) in prepared {
                let position = stream.version(Lsn(next)).unwrap();
                let single = writer.grant(position, previous, floor, TimeWindow::OPEN).unwrap();
                assert_eq!(staged.next(), Some((grant, key)));
                assert_eq!(grant, single);
                assert_eq!(grant.frame().position, position);
                assert_eq!(grant.frame().time, Some(grant.time));
                assert_eq!(key.version(), Some(position));
                assert_eq!(grant.time.assigned(), Ok(key.system_time));
                previous = Some(key.system_time);
                writer.took(position);
                next += 1;
            }
            assert_eq!(staged.next(), None);
            assert_eq!(staged.next(), None);
        }
        assert_eq!(previous, Some(Timestamp(i64::MAX - 1)));
        let first = stream.version(Lsn(next)).unwrap();
        assert_eq!(writer.batch(next, first, previous, Timestamp(0), 1), Err(Fault::Exhausted));
    }
}

#[test]
fn the_parallel_clock_reconstructs_raw_predecessors_only_on_success() {
    let seq = home(Version(0));
    let floor = Timestamp(i64::MIN);
    for previous in [None, Some(Timestamp(i64::MIN)), Some(Timestamp(i64::MAX - 2))] {
        let single = seq.grant(Version(1), previous, floor, TimeWindow::OPEN).unwrap();
        let mut batch = seq.batch(1, Version(1), previous, floor, 1).unwrap();
        let (grant, key) = batch.next().unwrap();
        assert_eq!(grant, single);
        assert_eq!(grant.time.predecessor, previous);
        assert_eq!(grant.time.assigned(), Ok(key.system_time));
        assert_eq!(batch.next(), None);
    }
    for previous in [Some(Timestamp(i64::MAX - 1)), Some(Timestamp(i64::MAX))] {
        let single = seq.grant(Version(1), previous, floor, TimeWindow::OPEN).unwrap();
        assert_eq!(single.time.predecessor, previous);
        assert_eq!(single.time.assigned(), Err(TimeRefusal::Exhausted));
        assert_eq!(seq.batch(1, Version(1), previous, floor, 1), Err(Fault::Exhausted));
        assert_eq!(seq.batch(1, Version(1), previous, floor, 0).unwrap().next(), None);
    }
}

#[test]
fn plan_checks_both_inclusive_position_limits_and_the_excluded_time_end() {
    let seq = home(Version(0));
    let last_id = i64::MAX as u64;
    for (next, first, floor) in [
        (u64::MAX - 1, 42, 0),
        (42, last_id - 1, 0),
        (42, 42, i64::MAX - 2),
        (u64::MAX - 1, last_id - 1, i64::MAX - 2),
    ] {
        let batch = |count| seq.batch(next, Version(first), None, Timestamp(floor), count);
        let (grant, key) = batch(2).unwrap().nth(1).unwrap();
        assert_eq!(grant.version, Version(first + 1));
        assert_eq!(key.version(), Some(grant.version));
        assert_eq!(key.system_time, Timestamp(floor + 1));
        assert_eq!(batch(3), Err(Fault::Exhausted));
        assert_eq!(seq.last(), Version(0));
    }
}

#[test]
fn an_empty_batch_skips_the_order_guard_and_an_overlap_precedes_exhaustion() {
    let mut seq = home(Version(u64::MAX));
    let first = Version(u64::MAX);
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(i64::MAX), 0).unwrap().next(), None);
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(1), 2), Err(Fault::Order));
    assert_eq!(seq.grant(first, None, Timestamp(1), TimeWindow::OPEN), Err(Fault::Order));
    seq.resume(Version(u64::MAX - 1));
    assert_eq!(seq.batch(u64::MAX, first, None, Timestamp(1), 1), Err(Fault::Exhausted));
    assert_eq!(seq.grant(first, None, Timestamp(1), TimeWindow::OPEN).unwrap().version, first);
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
