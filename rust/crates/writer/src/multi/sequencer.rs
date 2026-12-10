//! The sequencer (SHARD-v1 §3 step 2, §5 and §11 F13): it grants versions and system times to work that has already
//! arrived (V2), in batches.
//!
//! It lives in the home writer. A grant's first version is `max(last + 1, next home Lsn + d)`, its versions are
//! contiguous, and its times are today's `assign` against the database-wide predecessor with the batch's maximum floor.
//! Each grant names `(shard, epoch, home epoch)` (V9).
//!
//! At N = 1 the grant is an in-process call for one transaction at a time, and it returns exactly today's reservation:
//! the version of the writer's next log position, the next one too for a framed grant, and the time the
//! decision assigned itself before the sequencer granted times. The database-wide predecessor is then the home
//! pipeline's own, and the epochs are the writer's, constant while it holds the log. Aligned mode is the only mode: every
//! granted version is its record's log position plus the stream's offset `d`, which the grant checks.
//!
//! V6: home owns every global record, so its own pipeline speculates past an in-flight global record as today's
//! writer does, and no grant to home waits on one. [`GlobalGate`] is where the gate for the other shards goes.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::WriterEpoch;
use rtdb_log::frame_header::FrameCoordinates;
use rtdb_tx::{system_time::{self, TimeReq}, time_window::{TimeWindow, WindowFit}, transact::{Frame, GrantedTime}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

/// How many versions one transaction takes: its own, and the adjacent one of a framed grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Slots {
    One,
    Framed,
}

impl Slots {
    /// The slots of a transaction that takes a terminal record, or does not.
    pub(super) fn of(terminal: bool) -> Self {
        if terminal { Self::Framed } else { Self::One }
    }

    fn count(self) -> u64 {
        match self {
            Self::One => 1,
            Self::Framed => 2,
        }
    }
}

/// One arrived transaction's ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct GrantRequest {
    /// The time the transaction's system time may not fall below: the writer's ordering clock sample (the store
    /// reading floor included) and a managed appointment's receiver time.
    pub(super) floor: Timestamp,
    /// The time it asks for. Its observation is replaced by its batch's maximum floor.
    pub(super) time: TimeReq,
    /// The admitted window the transaction's instant must fall in (R55). The sequencer picks the instant, never the
    /// submission.
    pub(super) window: TimeWindow,
    pub(super) slots: Slots,
}

impl GrantRequest {
    /// The ask of a transaction that takes the observed time.
    pub(super) fn observed(floor: Timestamp, terminal: bool) -> Self {
        Self { floor, time: TimeReq::Observed(floor.0), window: TimeWindow::OPEN, slots: Slots::of(terminal) }
    }

    /// The ask of `request`, sampled at `floor`: every transaction takes the observed time, within its own window.
    pub(super) fn of(request: &rtdb_tx::transact::GuardedWrite, floor: Timestamp, terminal: bool) -> Self {
        Self { window: TimeWindow::of(request), ..Self::observed(floor, terminal) }
    }
}

/// The database-wide state a grant follows. At N = 1 it is the home writer's own: its next log position, and the time
/// of its pipeline's predecessor (`None` before the first transaction).
#[derive(Clone, Copy)]
pub(super) struct Predecessor {
    pub(super) next_lsn: Lsn,
    pub(super) time: Option<Timestamp>,
}

/// One transaction's grant: `(v, v + 1?, t, shard, epoch, home epoch)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Grant {
    pub(super) version: Version,
    /// `v + 1`, the version of the transaction's terminal record, when it takes one.
    pub(super) terminal: Option<Version>,
    pub(super) time: GrantedTime,
    /// Where the granted time sits against the transaction's window (R55): `Inside` where it has none, or the grant
    /// assigned no time. Anything else is the typed refusal the decision gives: no instant of the window is possible.
    pub(super) fit: WindowFit,
    pub(super) shard: ShardId,
    pub(super) epoch: u64,
    pub(super) home_epoch: WriterEpoch,
}

impl Grant {
    /// The frame the transaction is decided in: its version and its time.
    pub(super) fn frame(self) -> Frame {
        Frame::at(self.version).granted(self.time)
    }

    /// The highest version the grant takes.
    pub(super) fn last(self) -> Version {
        self.terminal.unwrap_or(self.version)
    }
}

/// V6: the global records a grant may not pass. Home owns every global record and speculates past its own in-flight
/// ones, so it has no gate; a grant to any other shard stops below the oldest uncommitted global record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GlobalGate {
    /// The grant goes to the owner of every global record: home.
    Owner,
    /// The grant goes to another shard, which may take no version at or above the oldest uncommitted global record.
    Shard { uncommitted: Option<Version> },
}

impl GlobalGate {
    /// The highest version a grant may take, `None` where nothing bounds it.
    fn ceiling(self) -> Option<Version> {
        match self {
            Self::Owner | Self::Shard { uncommitted: None } => None,
            Self::Shard { uncommitted: Some(global) } => Some(Version(global.0.saturating_sub(1))),
        }
    }
}

/// The shard a grant goes to, under its epoch (V9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Seat {
    pub(super) shard: ShardId,
    pub(super) epoch: u64,
}

/// How a grant's versions sit against the log positions of the frames that will hold them.
#[derive(Clone, Copy)]
enum Line {
    /// One stream: every version is its record's log position plus `d`, which the grant checks.
    Aligned,
    /// Stage 1 with more than one shard: every shard's frames share home's log, so a version is not a function of the
    /// position its frame lands at. Home appends in arrival order, so a frame's offset from its log position may fall
    /// below `d`, or below 0.
    Multiplexed,
}

/// The home writer's sequencer. `last` is the highest version taken; Lsns stay with the writer's own counter.
pub(super) struct Sequencer {
    last: Version,
    shard: ShardId,
    epoch: u64,
    home_epoch: WriterEpoch,
}

impl Sequencer {
    /// Home's sequencer under the writer epoch `home_epoch`, which is also home's own shard epoch, resuming after
    /// `last`.
    pub(super) fn home(home_epoch: WriterEpoch, last: Version) -> Self {
        Self { last, shard: ShardId::HOME, epoch: home_epoch.0, home_epoch }
    }

    /// Grants `batch` in order, after `after`, without taking anything: a transaction takes its grant once its decision
    /// appends ([`Self::took`]), and at N = 1 a grant left untaken is granted again.
    pub(super) fn grant(&self, stream: FrameCoordinates, after: Predecessor, gate: GlobalGate, batch: &[GrantRequest])
        -> Result<Vec<Grant>>
    {
        self.grant_on(Line::Aligned, Seat { shard: self.shard, epoch: self.epoch }, stream, after, gate, batch)
    }

    /// Grants `batch` in order to `seat` on home's multiplexed log (stage 1, SHARD-v1 V9), after `after`, without taking
    /// anything: the first version is `max(last + 1, next Lsn + d)`, the rest follow contiguously, and no version is
    /// tied to a log position. The caller takes the grant as soon as it hands it out ([`Self::took`]), since another
    /// shard may take the next versions before this one appends.
    pub(super) fn grant_to(&self, seat: Seat, stream: FrameCoordinates, after: Predecessor, gate: GlobalGate, batch: &[GrantRequest])
        -> Result<Vec<Grant>>
    {
        self.grant_on(Line::Multiplexed, seat, stream, after, gate, batch)
    }

    /// Home's writer epoch, which every grant names.
    pub(super) fn home_epoch(&self) -> WriterEpoch { self.home_epoch }

    /// The highest version taken: every later grant lies above it.
    pub(super) fn last(&self) -> Version { self.last }

    fn grant_on(&self, line: Line, seat: Seat, stream: FrameCoordinates, after: Predecessor, gate: GlobalGate, batch: &[GrantRequest])
        -> Result<Vec<Grant>>
    {
        let Some(floor) = batch.iter().map(|request| request.floor).max() else { return Ok(Vec::new()) };
        let mut version = Version(self.last.0.checked_add(1).ok_or_else(exhausted)?).max(stream.version(after.next_lsn)?);
        let mut lsn = after.next_lsn;
        let mut previous = after.time;
        let mut grants = Vec::with_capacity(batch.len());
        for (index, request) in batch.iter().enumerate() {
            // Aligned mode: every version is its record's log position plus `d`.
            if let Line::Aligned = line {
                stream.check_aligned(lsn, version)?;
            }
            let terminal = match request.slots {
                Slots::One => None,
                Slots::Framed => Some(Version(version.0.checked_add(1).ok_or_else(exhausted)?)),
            };
            let last = terminal.unwrap_or(version);
            if gate.ceiling().is_some_and(|ceiling| last > ceiling) {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant passes an uncommitted global record"));
            }
            let time = system_time::assign(None, previous.map(|time| time.0), observed_at(request.time, floor.0)).map(Timestamp);
            if let Ok(time) = time {
                previous = Some(time);
            }
            // R55: the instant is the line's, and the window is judged against it here, once.
            let fit = time.map_or(WindowFit::Inside, |time| request.window.fit(time));
            grants.push(Grant {
                version, terminal, time, fit, shard: seat.shard, epoch: seat.epoch, home_epoch: self.home_epoch,
            });
            if index + 1 < batch.len() {
                let taken = request.slots.count();
                version = Version(version.0.checked_add(taken).ok_or_else(exhausted)?);
                lsn = Lsn(lsn.0.checked_add(taken).ok_or_else(exhausted)?);
            }
        }
        Ok(grants)
    }

    /// Takes the versions through `last`, which the writer appended at.
    pub(super) fn took(&mut self, last: Version) {
        self.last = self.last.max(last);
    }

    /// Resumes after `last`: the writer's state was rebuilt from the log, or a framed cross-shard grant's unused versions were freed.
    pub(super) fn resume(&mut self, last: Version) {
        self.last = last;
    }
}

/// `request`, observing `floor`.
fn observed_at(request: TimeReq, floor: i64) -> TimeReq {
    match request {
        TimeReq::Observed(_) => TimeReq::Observed(floor),
        TimeReq::Hint { hint, .. } => TimeReq::Hint { hint, observed: floor },
    }
}

fn exhausted() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The log position space is exhausted")
}

#[cfg(test)]
mod tests {
    use super::*;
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
        /// A framed grant `(v, v + 1)`, as a SHARD-v1 §6 cross-shard transaction (`Slot`, `Settle`) takes.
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
        fn reserve(&self, stream: FrameCoordinates, kind: Kind, now: i64) -> (Version, Option<Version>, GrantedTime) {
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

    /// `grant_aligned_is_reserve`: at N = 1, granting each arrived transaction in turn returns today's reservation,
    /// over random workloads of plain and framed transactions, control records that take a log position
    /// between them, decisions that take nothing, freed versions after a terminal, and offsets `d`.
    #[test]
    fn a_grant_at_n1_is_todays_reservation() {
        for seed in 1..=64u64 {
            let mut draw = Draw(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let stream = FrameCoordinates::aligned(i64::try_from(draw.below(3) * 1_000).unwrap());
            let head = Lsn(draw.below(50));
            let epoch = WriterEpoch(draw.below(9) + 1);
            let mut today = Today { next: Lsn(head.0 + 1), previous: (head.0 > 0).then_some(500) };
            let mut sequencer = Sequencer::home(epoch, stream.version(head).unwrap());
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
                let grants = sequencer.grant(stream, after, GlobalGate::Owner, &[ask(kind, now)]).unwrap();
                let [grant] = grants.as_slice() else { panic!("one grant per request") };
                assert_eq!((grant.version, grant.terminal, grant.time), expected, "seed {seed}, {kind:?} at {now}");
                assert_eq!((grant.shard, grant.epoch, grant.home_epoch), (ShardId::HOME, epoch.0, epoch), "N = 1 epochs are constant");
                assert_eq!(grant.version.0 - stream.own_lsn(grant.version).unwrap().0, u64::try_from(stream.offset).unwrap(), "version − lsn == d");
                stream.check_aligned(today.next, grant.version).unwrap();
                // A decision that answers or fails takes nothing, and its versions are granted again.
                if draw.below(8) == 0 { continue; }
                let Ok(time) = grant.time else { continue };
                sequencer.took(grant.last());
                today.take(stream, grant.last(), time);
                if grant.terminal.is_some() { last_terminal = grant.terminal; }
            }
        }
    }

    #[test]
    fn a_batch_takes_contiguous_versions_and_increasing_times_from_its_maximum_floor() {
        let stream = FrameCoordinates::aligned(7);
        let sequencer = Sequencer::home(WriterEpoch(3), Version(16));
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(900)) };
        let batch = [
            GrantRequest::observed(Timestamp(100), false),
            GrantRequest::observed(Timestamp(1_000), true),
            GrantRequest::observed(Timestamp(50), false),
        ];
        let grants = sequencer.grant(stream, after, GlobalGate::Owner, &batch).unwrap();
        let shape: Vec<_> = grants.iter().map(|grant| (grant.version, grant.terminal, grant.time)).collect();
        assert_eq!(shape, vec![
            (Version(17), None, Ok(Timestamp(1_000))),
            (Version(18), Some(Version(19)), Ok(Timestamp(1_001))),
            (Version(20), None, Ok(Timestamp(1_002))),
        ]);
        assert!(sequencer.grant(stream, after, GlobalGate::Owner, &[]).unwrap().is_empty());
    }

    #[test]
    fn a_grant_starts_above_both_the_last_version_and_the_next_log_position() {
        let stream = FrameCoordinates::default();
        let after = Predecessor { next_lsn: Lsn(12), time: None };
        let behind = Sequencer::home(WriterEpoch(1), Version(4));
        assert_eq!(behind.grant(stream, after, GlobalGate::Owner, &[GrantRequest::observed(Timestamp(1), false)]).unwrap()[0].version,
            Version(12), "control records moved the next log position past the last version");
        let ahead = Sequencer::home(WriterEpoch(1), Version(12));
        let error = ahead.grant(stream, after, GlobalGate::Owner, &[GrantRequest::observed(Timestamp(1), false)]).unwrap_err();
        assert_eq!(error.code.name, "rtdb/stream-misaligned", "at N = 1 a version above the next log position is a hole");
    }

    #[test]
    fn a_shard_grant_names_its_seat_and_is_not_tied_to_log_positions() {
        let stream = FrameCoordinates::default();
        let sequencer = Sequencer::home(WriterEpoch(2), Version(20));
        let after = Predecessor { next_lsn: Lsn(12), time: Some(Timestamp(5)) };
        let seat = Seat { shard: ShardId(1), epoch: 4 };
        let batch = [GrantRequest::observed(Timestamp(9), false), GrantRequest::observed(Timestamp(9), false)];
        let grants = sequencer.grant_to(seat, stream, after, GlobalGate::Shard { uncommitted: None }, &batch).unwrap();
        assert_eq!(grants.iter().map(|grant| (grant.version, grant.time)).collect::<Vec<_>>(),
            vec![(Version(21), Ok(Timestamp(9))), (Version(22), Ok(Timestamp(10)))]);
        assert_eq!((grants[0].shard, grants[0].epoch, grants[0].home_epoch), (ShardId(1), 4, WriterEpoch(2)));
        let aligned = sequencer.grant(stream, after, GlobalGate::Owner, &batch[..1]).unwrap_err();
        assert_eq!(aligned.code.name, "rtdb/stream-misaligned", "home's own one-stream grant still checks alignment");
    }

    #[test]
    fn a_shard_grant_never_passes_an_uncommitted_global_record_and_home_s_does() {
        let stream = FrameCoordinates::default();
        let sequencer = Sequencer::home(WriterEpoch(1), Version(9));
        let after = Predecessor { next_lsn: Lsn(10), time: None };
        let seat = Seat { shard: ShardId(1), epoch: 1 };
        let request = [GrantRequest::observed(Timestamp(1), false)];
        let gated = sequencer.grant_to(seat, stream, after, GlobalGate::Shard { uncommitted: Some(Version(9)) }, &request).unwrap_err();
        assert_eq!(gated.code.name, "rtdb/transaction-order");
        assert_eq!(sequencer.grant(stream, after, GlobalGate::Owner, &request).unwrap()[0].version, Version(10), "home speculates past it");
    }

    #[test]
    fn a_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind() {
        let stream = FrameCoordinates::aligned(7);
        let sequencer = Sequencer::home(WriterEpoch(3), Version(16));
        let after = Predecessor { next_lsn: Lsn(10), time: Some(Timestamp(900)) };
        let window = |not_before, before| TimeWindow { not_before: not_before.map(Timestamp), before: before.map(Timestamp) };
        let asked = |window| GrantRequest { window, ..GrantRequest::observed(Timestamp(1_000), false) };
        // The line's time here is 1_000 (the floor above the predecessor 900), then 1_001, 1_002, 1_003.
        let batch = [
            asked(window(Some(500), Some(2_000))),
            asked(window(None, Some(1_002))),
            asked(window(None, Some(1_002))),
            asked(window(Some(1_500), None)),
            asked(TimeWindow::OPEN),
        ];
        let grants = sequencer.grant(stream, after, GlobalGate::Owner, &batch).unwrap();
        let shape: Vec<_> = grants.iter().map(|grant| (grant.time, grant.fit)).collect();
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
        let sequencer = Sequencer::home(WriterEpoch(1), Version(0));
        let after = Predecessor { next_lsn: Lsn(1), time: Some(Timestamp(i64::MAX - 1)) };
        let request = [GrantRequest { window: TimeWindow { not_before: None, before: Some(Timestamp(5)) }, ..GrantRequest::observed(Timestamp(0), false) }];
        let grants = sequencer.grant(stream, after, GlobalGate::Owner, &request).unwrap();
        assert_eq!((grants[0].time, grants[0].fit), (Err(TimeRefusal::Exhausted), WindowFit::Inside));
    }

    #[test]
    fn a_grant_carries_the_time_refusal_and_does_not_move_the_cursor() {
        let stream = FrameCoordinates::default();
        let mut sequencer = Sequencer::home(WriterEpoch(1), Version(0));
        let after = Predecessor { next_lsn: Lsn(1), time: Some(Timestamp(i64::MAX - 1)) };
        let request = [GrantRequest::observed(Timestamp(0), false)];
        let first = sequencer.grant(stream, after, GlobalGate::Owner, &request).unwrap();
        assert_eq!(first[0].time, Err(TimeRefusal::Exhausted));
        assert_eq!(sequencer.grant(stream, after, GlobalGate::Owner, &request).unwrap(), first, "granting takes nothing");
        sequencer.took(first[0].last());
        let after = Predecessor { next_lsn: Lsn(2), time: Some(Timestamp(5)) };
        assert_eq!(sequencer.grant(stream, after, GlobalGate::Owner, &request).unwrap()[0].version, Version(2));
        assert_eq!(first[0].frame(), Frame {
            position: Version(1), time: Some(Err(TimeRefusal::Exhausted)), commit_ts: None,
        });
    }
}
