//! How a writer releases retained log bytes.
//!
//! The keepers release a log one whole sealed segment at a time, once a published root covers it. Two causes ask for that:
//! this database's own quota, and keepers too full to leave a quorum with space. Both are one state with one relief path, so
//! they cannot ask for opposite steps: publish what is unpublished, roll the segment, publish the boundary
//! root, drop the segments below. The order matters. A roll that leaves rows only in the log frees nothing until their
//! root is published, so under pressure the root comes first.
//!
//! Keepers say that they are full only in the answer to an append. A database that stopped writing gets none, so it would
//! hold its log while others run out of space. While its log holds work or a sealed segment, it therefore appends a Beacon
//! once per `flush_max_age` without an answer (`WriterCore::quiet_probe_at`), the timer that also cuts its live rows. A
//! writer with nothing to release asks nothing.
//!
//! No other step waits for a timer or an idle database, and nothing repeats without progress: [`ReliefSchedule`] runs a step
//! at once when the log has moved since that step last ran, and backs off otherwise. While a history pin, a fork, a
//! suspension or an unreachable keeper holds the oldest sealed segment, the step is its drop, never another roll.

use std::time::Duration;

use logkeeper_contract::{Lsn, effects::Tick};
use rtdb_log::roll_bytes;

/// The pressure the writer last saw, kept in the seat across the writers it installs.
#[derive(Default)]
pub(super) struct LogPressure {
    noted: Option<Noted>,
    /// The bytes under the active segment, for the log floor and segment base they were counted at.
    sealed: Option<(Lsn, Lsn, u64)>,
}

/// The log when pressure was noted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Noted {
    head: Lsn,
    retained: u64,
}

/// What the relief decision reads of the applied prefix and its seat.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct LogLoad {
    pub(super) quota: Option<u64>,
    /// Every byte the quota charges.
    pub(super) retained: u64,
    /// The part in the active segment.
    pub(super) segment: u64,
    /// The active segment holds a record that is not upkeep.
    pub(super) work: bool,
    /// A sealed segment is still retained below the active one.
    pub(super) sealed: bool,
    /// A cut awaits its root.
    pub(super) cut: bool,
    /// Some applied row is in no file.
    pub(super) live: bool,
    /// The newest root covers the head at which pressure was noted.
    pub(super) flushed: bool,
    pub(super) crowded: bool,
    pub(super) noted: bool,
}

/// One step of the relief path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Relief {
    /// Upload and publish the pending cut.
    Publish,
    /// Cut the live rows, so their root is published before the roll.
    Cut,
    Roll,
    /// Drop the sealed segments a root covers.
    Drop,
    /// Append a Beacon to learn whether the keepers still lack space: only an append's answer says so.
    Probe,
    /// Measure the evidence kept below the history floor. It releases no log, so it comes after every step that does.
    Measure,
}

impl LogLoad {
    /// The segment alone holds its share of the quota. A segment of upkeep never comes due, however small the quota, or
    /// each roll would call for the next.
    fn due(&self) -> bool { self.work && self.quota.is_some_and(|quota| self.segment >= roll_bytes(quota)) }

    fn pressed(&self) -> bool { self.noted || self.crowded }

    /// Rolling early would release something. Below a sixteenth of the quota this database is not what fills it: an append
    /// too large for the free part was refused, and stays refused. Full keepers are filled by many small logs, so there
    /// any work counts.
    fn worth_rolling(&self) -> bool {
        self.work && (self.crowded || self.quota.is_none_or(|quota| self.segment >= (quota / 16).max(1)))
    }

    /// The next step, or `None` when the log needs none.
    /// Lean `RTDB.Writer.LogRelief.relief`.
    pub(super) fn relief(&self) -> Option<Relief> {
        let (pressed, due) = (self.pressed(), self.due());
        let early = pressed && self.worth_rolling();
        if self.cut {
            // A roll would supersede this cut and discard its upload, and its root may be what the drop needs.
            return (pressed || due || self.sealed).then_some(Relief::Publish);
        }
        if pressed && (due || early) && self.live && !self.flushed { return Some(Relief::Cut); }
        if due { return Some(Relief::Roll); }
        if self.sealed && (pressed || self.quota.is_some_and(|quota| self.retained >= roll_bytes(quota))) {
            return Some(Relief::Drop);
        }
        if early { return Some(Relief::Roll); }
        self.crowded.then_some(Relief::Probe)
    }

    /// Nothing is left that this writer could release.
    fn exhausted(&self) -> bool { !self.cut && !self.sealed && !self.due() && !self.worth_rolling() }
}

/// A step and the state of the log it would run in. An equal mark means the last run of the step changed nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReliefMark {
    pub(super) step: Relief,
    segment: Lsn,
    floor: Lsn,
    root: Option<Lsn>,
}

/// When the next step runs: at once after progress, else backing off.
#[derive(Default)]
pub(super) struct ReliefSchedule {
    last: Option<ReliefMark>,
    delay: Duration,
    next: Option<Tick>,
}

impl ReliefSchedule {
    const INITIAL_DELAY: Duration = Duration::from_secs(1);
    const MAX_DELAY: Duration = Duration::from_secs(32);

    pub(super) fn due(&self, mark: ReliefMark, now: Tick) -> Tick {
        if self.last == Some(mark) { self.next.unwrap_or(now) } else { now }
    }

    pub(super) fn ran(&mut self, mark: ReliefMark, now: Tick) {
        self.delay = if self.last == Some(mark) { (self.delay * 2).min(Self::MAX_DELAY) } else { Self::INITIAL_DELAY };
        self.last = Some(mark);
        self.next = Some(now.saturating_add(self.delay));
    }
}

impl super::WriterCore {
    /// Whether the keepers of this writer's segment last answered that too few of them have space left.
    pub(super) fn log_crowded(&self) -> bool { self.db_log.seat().is_some_and(|seat| seat.writer.crowded()) }

    /// Records that an append was refused for want of log space. Answers whether that is news.
    pub(super) fn note_log_pressure(&mut self) -> bool {
        let Some(state) = self.seat.phase.prefix() else { return false };
        if self.seat.log_pressure.noted.is_some() { return false; }
        self.seat.log_pressure.noted = Some(Noted { head: state.head, retained: state.retained_bytes() });
        true
    }

    /// The log's load at the applied head. It notes crowded keepers and forgets pressure that was relieved: bytes were
    /// released since it was noted, or none are left to release.
    fn log_load(&mut self) -> Option<LogLoad> {
        let crowded = self.log_crowded();
        if crowded { self.note_log_pressure(); }
        let quota = self.db_log.quota_bytes();
        let stand = self.db_log.seat()?.stand();
        let base = stand.segment.genesis.base;
        let state = self.seat.phase.prefix()?;
        let pressure = &mut self.seat.log_pressure;
        let retained = state.retained_bytes();
        let below = match pressure.sealed {
            Some((floor, at, below)) if (floor, at) == (state.floor, base) => below,
            _ => {
                let below = state.retained_below(base);
                pressure.sealed = Some((state.floor, base, below));
                below
            }
        };
        let segment = retained.saturating_sub(below);
        let watched = pressure.noted.is_some() || quota.is_some_and(|quota| segment >= roll_bytes(quota));
        let mut load = LogLoad {
            quota, retained, segment,
            work: watched && state.holds_work_from(base),
            sealed: !stand.tail.is_empty(),
            cut: state.cut.is_some(),
            live: state.transactions.head().live().latest_completed_tx().is_some(),
            flushed: pressure.noted.is_none_or(|noted| state.newest_root().is_some_and(|root| root.root_publish.through.0 >= noted.head.0)),
            crowded,
            noted: pressure.noted.is_some(),
        };
        if !crowded && pressure.noted.is_some_and(|noted| retained < noted.retained || load.exhausted()) {
            pressure.noted = None;
            load.noted = false;
        }
        Some(load)
    }

    /// The next relief step at a settled prefix, judged as if a pending cut had published when `after_cut`.
    pub(super) fn log_relief(&mut self, after_cut: bool) -> Option<ReliefMark> {
        self.settled_prefix().ok()?;
        let mut load = self.log_load()?;
        load.cut &= !after_cut;
        let step = load.relief().or_else(|| self.evidence_unmeasured().then_some(Relief::Measure))?;
        self.relief_mark(step)
    }

    fn relief_mark(&self, step: Relief) -> Option<ReliefMark> {
        let stand = self.db_log.seat()?.stand();
        Some(ReliefMark {
            step, segment: stand.segment.genesis.base, floor: stand.floor(),
            root: self.require_prefix().ok()?.newest_root().map(|root| root.at),
        })
    }

    /// When a writer that appends nothing asks the keepers for their space, or `None` while its log holds nothing it could
    /// release. A `flush_max_age` of zero turns this off with the cut by age.
    pub(super) fn quiet_probe_at(&self) -> Option<Tick> {
        let age = self.options.flush_max_age;
        if age.is_zero() { return None; }
        self.settled_prefix().ok()?;
        let stand = self.db_log.seat()?.stand();
        let releasable = !stand.tail.is_empty() || self.seat.phase.prefix()?.holds_work_from(stand.segment.genesis.base);
        if !releasable { return None; }
        self.seat.phase.writer()?.answered.checked_add(age)
    }

    /// The next step of the loop and when it runs: the relief the log asks for, else the question of a quiet writer. A
    /// measure of evidence can repeat for a day, so it does not hold the question back; `relieve_log` measures beside
    /// every step.
    pub(super) fn next_relief(&mut self, schedule: &ReliefSchedule, now: Tick) -> Option<(ReliefMark, Tick)> {
        let asked = self.log_relief(false);
        if let Some(at) = self.quiet_probe_at() && quiet_probe_goes(asked.map(|mark| mark.step), at <= now) {
            let mark = self.relief_mark(Relief::Probe)?;
            return Some((mark, schedule.due(mark, now).max(at)));
        }
        asked.map(|mark| (mark, schedule.due(mark, now)))
    }

    /// Whether the segment rolls once the pending cut publishes, so no further cut may start ahead of it.
    pub(super) fn log_roll_next(&mut self, schedule: &ReliefSchedule, now: Tick) -> bool {
        self.log_relief(true).is_some_and(|mark| mark.step == Relief::Roll && schedule.due(mark, now) <= now)
    }
}

/// Whether the question of a quiet writer goes ahead of the step the log asks for.
fn quiet_probe_goes(asked: Option<Relief>, due: bool) -> bool {
    match asked {
        None => true,
        Some(Relief::Measure) => due,
        Some(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALM: LogLoad = LogLoad {
        quota: Some(1 << 20), retained: 0, segment: 0, work: true, sealed: false, cut: false, live: true, flushed: true,
        crowded: false, noted: false,
    };

    #[test]
    fn a_segment_rolls_by_its_own_bytes_once_no_cut_is_pending() {
        let below = LogLoad { retained: (1 << 18) - 1, segment: (1 << 18) - 1, ..CALM };
        assert_eq!(below.relief(), None);
        let due = LogLoad { retained: 1 << 18, segment: 1 << 18, ..CALM };
        assert_eq!(due.relief(), Some(Relief::Roll));
        assert_eq!(LogLoad { cut: true, ..due }.relief(), Some(Relief::Publish));
        assert_eq!(LogLoad { sealed: true, ..due }.relief(), Some(Relief::Roll), "a held segment does not stop the next from ending");
        assert_eq!(LogLoad { quota: None, ..due }.relief(), None);
    }

    #[test]
    fn a_segment_of_upkeep_never_rolls_however_small_the_quota() {
        for crowded in [false, true] {
            for noted in [false, true] {
                let load = LogLoad { quota: Some(1), retained: 900, segment: 900, work: false, crowded, noted, ..CALM };
                assert_ne!(load.relief(), Some(Relief::Roll), "{load:?}");
            }
        }
    }

    #[test]
    fn both_causes_of_pressure_publish_before_they_roll_and_drop_after() {
        for (crowded, noted) in [(true, true), (false, true)] {
            let mut load = LogLoad { retained: 1 << 17, segment: 1 << 17, flushed: false, crowded, noted, ..CALM };
            assert_eq!(load.relief(), Some(Relief::Cut));
            load.cut = true;
            assert_eq!(load.relief(), Some(Relief::Publish));
            load = LogLoad { cut: false, live: false, flushed: true, ..load };
            assert_eq!(load.relief(), Some(Relief::Roll));
            load = LogLoad { sealed: true, cut: true, segment: 200, work: false, ..load };
            assert_eq!(load.relief(), Some(Relief::Publish));
            load.cut = false;
            assert_eq!(load.relief(), Some(Relief::Drop));
            load = LogLoad { sealed: false, retained: 200, ..load };
            assert_eq!(load.relief(), crowded.then_some(Relief::Probe));
            assert!(load.exhausted());
        }
    }

    #[test]
    fn a_held_segment_is_retried_and_never_answered_with_an_early_roll() {
        let held = LogLoad { retained: 1 << 19, segment: 1 << 17, sealed: true, noted: true, ..CALM };
        assert_eq!(held.relief(), Some(Relief::Drop));
        assert_eq!(LogLoad { crowded: true, ..held }.relief(), Some(Relief::Drop));
    }

    #[test]
    fn a_quiet_writer_asks_when_the_log_needs_no_other_step() {
        assert!(quiet_probe_goes(None, false) && quiet_probe_goes(None, true));
        assert!(quiet_probe_goes(Some(Relief::Measure), true) && !quiet_probe_goes(Some(Relief::Measure), false));
        for step in [Relief::Publish, Relief::Cut, Relief::Roll, Relief::Drop, Relief::Probe] {
            assert!(!quiet_probe_goes(Some(step), true), "{step:?}");
        }
    }

    #[test]
    fn a_step_repeats_at_once_only_after_the_log_moved() {
        let mark = ReliefMark { step: Relief::Drop, segment: Lsn(9), floor: Lsn(1), root: None };
        let mut schedule = ReliefSchedule::default();
        let start = Tick::from_std(std::time::Instant::now());
        assert_eq!(schedule.due(mark, start), start);
        for delay in [1, 2, 4, 8, 16, 32, 32] {
            schedule.ran(mark, start);
            assert_eq!(schedule.due(mark, start), start.saturating_add(Duration::from_secs(delay)));
        }
        let moved = ReliefMark { floor: Lsn(9), ..mark };
        assert_eq!(schedule.due(moved, start), start);
        schedule.ran(moved, start);
        assert_eq!(schedule.due(moved, start), start.saturating_add(Duration::from_secs(1)));
    }
}
