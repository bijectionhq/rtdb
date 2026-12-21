//! The sequencer (SHARD-v1 §3 step 2): it grants versions and system times to work that has already arrived (V2), in
//! batches.
//!
//! It lives in the writer. A grant's first version is `max(last + 1, next Lsn + d)`, its versions are contiguous, and
//! its times are today's `assign` against the writer's predecessor with the batch's maximum floor.
//!
//! The grant is an in-process call, and it returns exactly the reservation of the writer's next log position: its
//! version, the next one too for a framed grant, and the time the decision assigns itself. Aligned mode is the only
//! mode: every granted version is its record's log position plus the stream's offset `d`, which the grant checks.

use logkeeper_contract::Lsn;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_tx::{system_time::TimeReq, time_window::{TimeWindow, WindowFit}, transact::{Frame, GrantedTime}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

/// How many versions one transaction takes: its own, and the adjacent one of a framed grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Slots {
    One,
    Framed,
}

impl Slots {
    /// The slots of a transaction that takes a terminal record, or does not.
    pub fn of(terminal: bool) -> Self {
        if terminal { Self::Framed } else { Self::One }
    }
}

/// One arrived transaction's ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrantRequest {
    /// The time the transaction's system time may not fall below: the writer's ordering clock sample (the store
    /// reading floor included) and a managed appointment's receiver time.
    pub floor: Timestamp,
    /// The time it asks for. Its observation is replaced by its batch's maximum floor.
    pub time: TimeReq,
    /// The admitted window the transaction's instant must fall in (R55). The sequencer picks the instant, never the
    /// submission.
    pub window: TimeWindow,
    pub slots: Slots,
}

impl GrantRequest {
    /// The ask of a transaction that takes the observed time.
    pub fn observed(floor: Timestamp, terminal: bool) -> Self {
        Self { floor, time: TimeReq::Observed(floor.0), window: TimeWindow::OPEN, slots: Slots::of(terminal) }
    }

    /// The ask of `request`, sampled at `floor`: every transaction takes the observed time, within its own window.
    pub fn of(request: &rtdb_tx::transact::GuardedWrite, floor: Timestamp, terminal: bool) -> Self {
        Self { window: TimeWindow::of(request), ..Self::observed(floor, terminal) }
    }
}

/// The state a grant follows: the writer's next log position, and the time of its pipeline's predecessor (`None` before
/// the first transaction).
#[derive(Clone, Copy)]
pub struct Predecessor {
    pub next_lsn: Lsn,
    pub time: Option<Timestamp>,
}

/// One transaction's grant: `(v, v + 1?, t)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Grant {
    pub version: Version,
    /// `v + 1`, the version of the transaction's terminal record, when it takes one.
    pub terminal: Option<Version>,
    pub time: GrantedTime,
    /// Where the granted time sits against the transaction's window (R55): `Inside` where it has none, or the grant
    /// assigned no time. Anything else is the typed refusal the decision gives: no instant of the window is possible.
    pub fit: WindowFit,
}

impl Grant {
    /// The frame the transaction is decided in: its version and its time.
    pub fn frame(self) -> Frame {
        Frame::at(self.version).granted(self.time)
    }

    /// The highest version the grant takes.
    pub fn last(self) -> Version {
        self.terminal.unwrap_or(self.version)
    }
}

/// The writer's sequencer. `last` is the highest version taken; Lsns stay with the writer's own counter.
pub struct Sequencer {
    last: Version,
}

impl Sequencer {
    /// The writer's sequencer, resuming after `last`.
    pub fn home(last: Version) -> Self {
        Self { last }
    }

    /// The highest version taken: every later grant lies above it.
    pub fn last(&self) -> Version { self.last }

    /// Grants `batch` in order, after `after`, without taking anything: a transaction takes its grant once its decision
    /// appends ([`Self::took`]), and a grant left untaken is granted again.
    pub fn grant(&self, stream: FrameCoordinates, after: Predecessor, batch: &[GrantRequest]) -> Result<Vec<Grant>> {
        let Some(floor) = batch.iter().map(|request| request.floor).max() else { return Ok(Vec::new()) };
        let mut version = Version(self.last.0.checked_add(1).ok_or_else(exhausted)?).max(stream.version(after.next_lsn)?);
        let mut lsn = after.next_lsn;
        let mut previous = after.time;
        let mut grants = Vec::with_capacity(batch.len());
        for (index, request) in batch.iter().enumerate() {
            // Aligned mode: every version is its record's log position plus `d`.
            stream.check_aligned(lsn, version)?;
            let terminal = match request.slots {
                Slots::One => None,
                Slots::Framed => Some(Version(version.0.checked_add(1).ok_or_else(exhausted)?)),
            };
            let time = GrantedTime { predecessor: previous, request: observed_at(request.time, floor.0), lead: None };
            let assigned = time.assigned();
            if let Ok(assigned) = assigned {
                previous = Some(assigned);
            }
            // R55: the instant is the line's, and the window is judged against it here, once.
            let fit = assigned.map_or(WindowFit::Inside, |time| request.window.fit(time));
            let grant = Grant { version, terminal, time, fit };
            grants.push(grant);
            if index + 1 < batch.len() {
                let next = grant.last().0.checked_add(1).ok_or_else(exhausted)?;
                let taken = next - grant.version.0;
                version = Version(next);
                lsn = Lsn(lsn.0.checked_add(taken).ok_or_else(exhausted)?);
            }
        }
        Ok(grants)
    }

    /// Takes the versions through `last`, which the writer appended at.
    pub fn took(&mut self, last: Version) {
        self.last = self.last.max(last);
    }

    /// Resumes after `last`: the writer's state was rebuilt from the log, or a framed grant's unused versions were freed.
    pub fn resume(&mut self, last: Version) {
        self.last = last;
    }
}

/// `request`, observing `floor`.
fn observed_at(request: TimeReq, floor: i64) -> TimeReq {
    match request {
        TimeReq::Observed(_) => TimeReq::Observed(floor),
        TimeReq::Hint { hint, .. } => TimeReq::Hint { hint: hint.max(floor), observed: floor },
    }
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The log position space is exhausted")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_tx::system_time;
    use rtdb_tx::system_time::TimeRefusal;

    /// A small deterministic generator, so a failing case replays.
    struct Draw(u64);

    impl Draw {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
    }

    /// One arrived transaction of a random workload.
    #[derive(Clone, Copy, Debug)]
    enum Kind {
        Plain,
        /// A framed grant `(v, v + 1)`, a timed write's terminal slot.
        Framed { floor_bump: Option<i64> },
    }

    /// Today's reservation, before the sequencer: the writer's `frame` took the version of its next log position, and
    /// the next one for a framed second slot; the decision assigned its time against the speculative head with the
    /// observed floor; `took` moved the next log position past the last taken version.
    struct Today {
        next: Lsn,
        previous: Option<i64>,
    }

    impl Today {
        fn reserve(&self, stream: FrameCoordinates, kind: Kind, now: i64) -> (Version, Option<Version>, std::result::Result<Timestamp, system_time::TimeRefusal>) {
            let position = stream.version(self.next).unwrap();
            let terminal = match kind {
                Kind::Plain => None,
                Kind::Framed { .. } => Some(Version(position.0.checked_add(1).unwrap())),
            };
            let bump = match kind { Kind::Framed { floor_bump } => floor_bump.unwrap_or(i64::MIN), _ => i64::MIN };
            let time = system_time::assign(None, self.previous, TimeReq::Observed(now.max(bump))).map(Timestamp);
            (position, terminal, time)
        }

        fn take(&mut self, stream: FrameCoordinates, last: Version, time: Timestamp) {
            self.next = Lsn(stream.own_lsn(last).unwrap().0 + 1);
            self.previous = Some(time.0);
        }
    }

    fn ask(kind: Kind, now: i64) -> GrantRequest {
        match kind {
            Kind::Plain => GrantRequest::observed(Timestamp(now), false),
            Kind::Framed { floor_bump } => GrantRequest::observed(Timestamp(now.max(floor_bump.unwrap_or(i64::MIN))), true),
        }
    }

    fn kind(draw: &mut Draw) -> Kind {
        match draw.below(4) {
            0 => Kind::Framed { floor_bump: None },
            1 => Kind::Framed { floor_bump: (draw.below(2) == 0).then(|| draw.below(1_000) as i64 + 400) },
            _ => Kind::Plain,
        }
    }

    /// `grant_aligned_is_reserve`: granting each arrived transaction in turn returns today's reservation,
    /// over random workloads of plain and framed transactions, control records that take a log position
    /// between them, decisions that take nothing, freed versions after a terminal, and offsets `d`.
    #[test]
    fn a_grant_is_todays_reservation() {
        for seed in 1..=64u64 {
            let mut draw = Draw(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let stream = FrameCoordinates::aligned(i64::try_from(draw.below(3) * 1_000).unwrap());
            let head = Lsn(draw.below(50));
            let mut today = Today { next: Lsn(head.0 + 1), previous: (head.0 > 0).then_some(500) };
            let mut sequencer = Sequencer::home(stream.version(head).unwrap());
            let mut last_terminal = None;
            for _ in 0..200 {
                match draw.below(10) {
                    0 => {
                        // A control record (`Pin`, `Beacon`, …) takes the next log position, and with it a version.
                        today.next = Lsn(today.next.0 + 1);
                        continue;
                    }
                    1 if last_terminal.is_some() => {
                        // Freed versions after the terminal.
                        let terminal: Version = last_terminal.take().unwrap();
                        today.next = Lsn(stream.own_lsn(terminal).unwrap().0 + 1);
                        sequencer.resume(terminal);
                        continue;
                    }
                    _ => {}
                }
                let kind = kind(&mut draw);
                let now = draw.below(2_000) as i64;
                let expected = today.reserve(stream, kind, now);
                let after = Predecessor { next_lsn: today.next, time: today.previous.map(Timestamp) };
                let grants = sequencer.grant(stream, after, &[ask(kind, now)]).unwrap();
                let [grant] = grants.as_slice() else { panic!("one grant per request") };
                assert_eq!((grant.version, grant.terminal, grant.time.assigned()), expected, "seed {seed}, {kind:?} at {now}");
                assert_eq!(grant.version.0 - stream.own_lsn(grant.version).unwrap().0, u64::try_from(stream.offset).unwrap(), "version − lsn == d");
                stream.check_aligned(today.next, grant.version).unwrap();
                // A decision that answers or fails takes nothing, and its versions are granted again.
                if draw.below(8) == 0 { continue; }
                let Ok(time) = grant.time.assigned() else { continue };
                sequencer.took(grant.last());
                today.take(stream, grant.last(), time);
                if grant.terminal.is_some() { last_terminal = grant.terminal; }
            }
        }
    }

    #[test]
    fn a_batch_takes_contiguous_versions_and_increasing_times_from_its_maximum_floor() {
        let stream = FrameCoordinates::aligned(7);
        let sequencer = Sequencer::home(Version(16));
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(900)) };
        let batch = [
            GrantRequest::observed(Timestamp(100), false),
            GrantRequest::observed(Timestamp(1_000), true),
            GrantRequest::observed(Timestamp(50), false),
        ];
        let grants = sequencer.grant(stream, after, &batch).unwrap();
        let shape: Vec<_> = grants.iter().map(|grant| (grant.version, grant.terminal, grant.time.assigned())).collect();
        assert_eq!(shape, vec![
            (Version(17), None, Ok(Timestamp(1_000))),
            (Version(18), Some(Version(19)), Ok(Timestamp(1_001))),
            (Version(20), None, Ok(Timestamp(1_002))),
        ]);
        assert!(sequencer.grant(stream, after, &[]).unwrap().is_empty());
    }

    #[test]
    fn only_a_following_request_needs_the_successor_of_the_terminal() {
        let sequencer = Sequencer::home(Version(0));
        let after = Predecessor { next_lsn: Lsn(u64::MAX - 1), time: None };
        let framed = GrantRequest::observed(Timestamp(1), true);
        let plain = GrantRequest::observed(Timestamp(1), false);
        for offset in [0, -1] {
            let stream = FrameCoordinates::aligned(offset);
            let last = sequencer.grant(stream, after, &[framed]).unwrap()[0].last();
            assert_eq!(last, stream.version(Lsn(u64::MAX)).unwrap());
            let error = sequencer.grant(stream, after, &[framed, plain]).unwrap_err();
            assert_eq!(error.code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
            let pair = sequencer.grant(stream, after, &[plain, plain]).unwrap();
            assert_eq!(pair[1].version, last);
            assert_eq!(sequencer.last(), Version(0));
        }
    }

    #[test]
    fn a_grant_starts_above_both_the_last_version_and_the_next_log_position() {
        let stream = FrameCoordinates::default();
        let after = Predecessor { next_lsn: Lsn(12), time: None };
        let behind = Sequencer::home(Version(4));
        assert_eq!(behind.grant(stream, after, &[GrantRequest::observed(Timestamp(1), false)]).unwrap()[0].version,
            Version(12), "control records moved the next log position past the last version");
        let ahead = Sequencer::home(Version(12));
        let error = ahead.grant(stream, after, &[GrantRequest::observed(Timestamp(1), false)]).unwrap_err();
        assert_eq!(error.code.name, "rtdb/stream-misaligned", "a version above the next log position is a hole");
    }

    #[test]
    fn a_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind() {
        let stream = FrameCoordinates::aligned(7);
        let sequencer = Sequencer::home(Version(16));
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(900)) };
        let window = |not_before: Option<i64>, before: Option<i64>| TimeWindow { not_before: not_before.map(Timestamp), before: before.map(Timestamp) };
        let asked = |window| GrantRequest { window, ..GrantRequest::observed(Timestamp(1_000), false) };
        // The line's time here is 1_000 (the floor above the predecessor 900), then 1_001, 1_002, 1_003.
        let batch = [
            asked(window(Some(500), Some(2_000))),
            asked(window(None, Some(1_002))),
            asked(window(None, Some(1_002))),
            asked(window(Some(1_500), None)),
            asked(TimeWindow::OPEN),
        ];
        let grants = sequencer.grant(stream, after, &batch).unwrap();
        let shape: Vec<_> = grants.iter().map(|grant| (grant.time.assigned(), grant.fit)).collect();
        assert_eq!(shape, vec![
            (Ok(Timestamp(1_000)), WindowFit::Inside),
            (Ok(Timestamp(1_001)), WindowFit::Inside),
            (Ok(Timestamp(1_002)), WindowFit::Late),
            (Ok(Timestamp(1_003)), WindowFit::Early),
            (Ok(Timestamp(1_004)), WindowFit::Inside),
        ], "the instant is the line's; the window only judges it, and a refused one still takes its slot");
    }

    #[test]
    fn a_grant_that_assigns_no_time_has_no_window_verdict() {
        let stream = FrameCoordinates::default();
        let sequencer = Sequencer::home(Version(0));
        let after = Predecessor { next_lsn: Lsn(1), time: Some(Timestamp(i64::MAX - 1)) };
        let request = [GrantRequest { window: TimeWindow { not_before: None, before: Some(Timestamp(5)) }, ..GrantRequest::observed(Timestamp(0), false) }];
        let grants = sequencer.grant(stream, after, &request).unwrap();
        assert_eq!((grants[0].time.assigned(), grants[0].fit), (Err(TimeRefusal::Exhausted), WindowFit::Inside));
    }

    #[test]
    fn a_grant_carries_the_time_refusal_and_does_not_move_the_cursor() {
        let stream = FrameCoordinates::default();
        let mut sequencer = Sequencer::home(Version(0));
        let after = Predecessor { next_lsn: Lsn(1), time: Some(Timestamp(i64::MAX - 1)) };
        let request = [GrantRequest::observed(Timestamp(0), false)];
        let first = sequencer.grant(stream, after, &request).unwrap();
        assert_eq!(first[0].time.assigned(), Err(TimeRefusal::Exhausted));
        assert_eq!(sequencer.grant(stream, after, &request).unwrap(), first, "granting takes nothing");
        sequencer.took(first[0].last());
        let after = Predecessor { next_lsn: Lsn(2), time: Some(Timestamp(5)) };
        assert_eq!(sequencer.grant(stream, after, &request).unwrap()[0].version, Version(2));
        assert_eq!(first[0].frame(), Frame {
            position: Version(1), time: Some(first[0].time), census_moment: None, witnessed_lower: None,
            witnessed_upper: None,
        });
    }
}
