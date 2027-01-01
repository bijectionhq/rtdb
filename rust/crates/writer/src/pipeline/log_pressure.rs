//! How a writer releases retained log bytes.
//!
//! The log keeps every record above its installed root. So a writer frees space in two steps: it publishes a root over what
//! it wrote, and trims the log to that root. The database's own quota asks for them: by a quarter of it that no root covers,
//! or by an append that it refused.
//!
//! No step waits for a timer or an idle database, and nothing repeats without progress: [`ReliefSchedule`] runs a step at once
//! when the log has moved since that step last ran, and backs off otherwise. While a suspension or an unreachable store holds
//! the trim, the step stays the trim, and no other root is cut.

use std::time::Duration;

use bijection_effects::Tick;
use rtdb_storage_encoding::coord::Lsn;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relief_step;
use relief_step::{LoadFacts, due_bytes, reaches_due, relieved};
pub(super) use relief_step::{Release, Relief, ReliefWork, relief_work};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_pressure_w33_step;

/// The pressure the writer last saw, kept in the seat across the writers it installs.
#[derive(Default)]
pub(super) struct LogPressure {
    noted: Option<Noted>,
    /// The bytes that the newest root covers, for the log floor and the end of the root that they were counted at.
    covered: Option<(Lsn, Lsn, u64)>,
}

impl LogPressure {
    /// The retained bytes of `state` below `end`, counted once for each log floor and root.
    fn bytes_below(&mut self, state: &super::Committed, end: Lsn) -> u64 {
        let cached = self.covered.and_then(|(floor, at, below)| {
            relief_step::cached_below(floor.0, at.0, below, state.floor.0, end.0)
        });
        if let Some(below) = cached { return below; }
        let below = state.retained_below(end);
        self.covered = Some((state.floor, end, below));
        below
    }

    /// Forgets the noted pressure that `load` shows to be relieved.
    fn clear_relieved(&mut self, load: &mut LogLoad) {
        if self.noted.is_some_and(|noted| relieved(noted.retained, load.retained, load.facts())) {
            self.noted = None;
            load.noted = false;
        }
    }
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
    /// The part above the newest root.
    pub(super) uncovered: u64,
    /// A record above the newest root is not upkeep.
    pub(super) work: bool,
    /// The newest root covers records that the log still holds.
    pub(super) trims: bool,
    /// A cut awaits its root.
    pub(super) cut: bool,
    /// Some applied row is in no file.
    pub(super) live: bool,
    pub(super) noted: bool,
}

impl LogLoad {
    /// The facts of the relief decision. Below a sixteenth of the quota this database is not what fills it: an append too
    /// large for the free part was refused, and stays refused.
    fn facts(&self) -> LoadFacts {
        let threshold = self.quota.map(due_bytes);
        LoadFacts {
            work: self.work, trims: self.trims, cut: self.cut, live: self.live, noted: self.noted,
            full: reaches_due(self.uncovered, threshold),
            share: relief_step::has_share(self.uncovered, self.quota),
            heavy: reaches_due(self.retained, threshold),
        }
    }

    /// The next step, or `None` when the log needs none.
    fn relief(&self) -> Option<Relief> { relief_step::relief(self.facts()) }

    /// Nothing is left that this writer could release.
    #[cfg(test)]
    fn exhausted(&self) -> bool { relief_step::exhausted(self.facts()) }
}

/// A step and the state of the log it would run in. An equal mark means the last run of the step changed nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ReliefMark {
    pub(super) step: Relief,
    floor: Lsn,
    root: Option<Lsn>,
}

/// When the next step runs: at once after progress, else backing off.
#[derive(Default)]
pub(super) struct ReliefSchedule(Option<ReliefRun>);

struct ReliefRun {
    mark: ReliefMark,
    pause: Duration,
    next: Tick,
}

impl ReliefSchedule {
    const INITIAL_DELAY: Duration = Duration::from_secs(1);
    const MAX_DELAY: Duration = Duration::from_secs(32);

    pub(super) fn due(&self, mark: ReliefMark, now: Tick) -> Tick {
        self.repeated(mark).map_or(now, |run| run.next)
    }

    pub(super) fn ran(&mut self, mark: ReliefMark, now: Tick) {
        let pause = rtdb_domain::pause::next_pause(self.repeated(mark).map(|run| run.pause), Self::INITIAL_DELAY, Self::MAX_DELAY);
        self.0 = Some(ReliefRun { mark, pause, next: now.saturating_add(pause) });
    }

    /// The last run, if it was of the same step over the same log.
    fn repeated(&self, mark: ReliefMark) -> Option<&ReliefRun> {
        let run = self.0.as_ref()?;
        let place = |m: ReliefMark| (m.floor.0, m.root.map(|at| at.0));
        relief_step::retry_run(run, run.mark.step == mark.step, place(run.mark), place(mark))
    }
}

impl super::WriterCore {
    /// Records that an append was refused for want of log space. Answers whether that is news.
    pub(super) fn note_log_pressure(&mut self) -> bool {
        let Some(state) = self.seat.phase.prefix() else { return false };
        let (noted, fresh) = relief_step::first_pressure(
            self.seat.log_pressure.noted, Noted { head: state.head, retained: state.retained_bytes() },
        );
        self.seat.log_pressure.noted = Some(noted);
        fresh
    }

    /// The log's load at the applied head. It forgets pressure that was relieved: bytes were released since it was noted, or
    /// none are left to release.
    fn log_load(&mut self) -> Option<LogLoad> {
        let quota = self.options.log_quota_bytes;
        let state = self.seat.phase.prefix()?;
        let pressure = &mut self.seat.log_pressure;
        let end = state.newest_root().map_or(state.floor, |root| Lsn(root.root_publish.through.0.saturating_add(1)));
        let retained = state.retained_bytes();
        let uncovered = relief_step::uncovered_bytes(retained, pressure.bytes_below(state, end));
        let watched = relief_step::watches_uncovered(pressure.noted.is_some(), uncovered, quota.map(due_bytes));
        let mut load = LogLoad {
            quota, retained, uncovered,
            work: watched && state.holds_work_from(end),
            trims: end > state.floor,
            cut: state.cut.is_some(),
            live: state.transactions.head().live().latest_completed_tx().is_some(),
            noted: pressure.noted.is_some(),
        };
        pressure.clear_relieved(&mut load);
        Some(load)
    }

    /// The next relief step at a settled prefix.
    fn log_relief(&mut self) -> Option<ReliefMark> {
        self.settled_prefix().ok()?;
        let load = self.log_load()?;
        let step = log_pressure_w33_step::asked_step(load.relief(), self.evidence_unmeasured())?;
        let state = self.seat.phase.prefix()?;
        Some(ReliefMark { step, floor: state.floor, root: state.newest_root().map(|root| root.at) })
    }

    /// The next step of the loop and when it runs.
    pub(super) fn next_relief(&mut self, schedule: &ReliefSchedule, now: Tick) -> Option<(ReliefMark, Tick)> {
        self.log_relief().map(|mark| (mark, schedule.due(mark, now)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALM: LogLoad = LogLoad {
        quota: Some(1 << 20), retained: 0, uncovered: 0, work: true, trims: false, cut: false, live: true, noted: false,
    };

    #[test]
    fn a_trim_or_a_root_invalidates_the_covered_count() {
        let saved = |floor, end| relief_step::cached_below(1, 5, 40, floor, end);
        assert_eq!(saved(1, 5), Some(40));
        assert_eq!(saved(2, 5), None);
        assert_eq!(saved(1, 6), None);
        let uncovered = relief_step::uncovered_bytes(50, saved(1, 5).unwrap());
        assert!(!relief_step::watches_uncovered(false, uncovered, Some(11)));
        assert!(relief_step::watches_uncovered(false, uncovered, Some(10)));
        assert!(!relief_step::watches_uncovered(false, uncovered, None));
        assert!(relief_step::watches_uncovered(true, uncovered, None));
        assert_eq!(relief_step::uncovered_bytes(5, 6), 0);
    }

    #[test]
    fn a_quarter_of_the_quota_without_a_root_asks_for_one() {
        let below = LogLoad { retained: (1 << 18) - 1, uncovered: (1 << 18) - 1, ..CALM };
        assert_eq!(below.relief(), None);
        let due = LogLoad { retained: 1 << 18, uncovered: 1 << 18, ..CALM };
        assert_eq!(due.relief(), Some(Relief::Cut));
        assert_eq!(LogLoad { live: false, ..due }.relief(), Some(Relief::Root));
        assert_eq!(LogLoad { cut: true, ..due }.relief(), Some(Relief::Publish));
        assert_eq!(LogLoad { trims: true, ..due }.relief(), Some(Relief::Trim), "the root that stands lets bytes go first");
        assert_eq!(LogLoad { quota: None, ..due }.relief(), None);
    }

    #[test]
    fn records_of_upkeep_never_ask_for_a_root_however_small_the_quota() {
        for noted in [false, true] {
            let load = LogLoad { quota: Some(1), retained: 900, uncovered: 900, work: false, noted, ..CALM };
            assert_eq!(load.relief(), None, "{load:?}");
        }
    }

    #[test]
    fn pressure_publishes_and_then_trims() {
        let mut load = LogLoad { retained: 1 << 17, uncovered: 1 << 17, noted: true, ..CALM };
        assert_eq!(load.relief(), Some(Relief::Cut));
        load.cut = true;
        assert_eq!(load.relief(), Some(Relief::Publish));
        load = LogLoad { cut: false, live: false, trims: true, uncovered: 200, work: false, ..load };
        assert_eq!(load.relief(), Some(Relief::Trim));
        load = LogLoad { trims: false, retained: 200, ..load };
        assert_eq!(load.relief(), None);
        assert!(load.exhausted());
        assert_eq!(LogLoad { uncovered: (1 << 16) - 1, ..CALM }.relief(), None);
        assert!(!relief_step::has_share(0, Some(1)));
        assert!(relief_step::has_share(1, Some(1)));
        assert!(relief_step::has_share(0, None));
    }

    #[test]
    fn a_step_repeats_at_once_only_after_the_log_moved() {
        let mark = ReliefMark { step: Relief::Trim, floor: Lsn(1), root: None };
        let mut schedule = ReliefSchedule::default();
        let start = Tick::from_std(std::time::Instant::now());
        assert_eq!(schedule.due(mark, start), start);
        for delay in [1, 2, 4, 8, 16, 32, 32] {
            schedule.ran(mark, start);
            assert_eq!(schedule.due(mark, start), start.saturating_add(Duration::from_secs(delay)));
        }
        for changed in [ReliefMark { step: Relief::Root, ..mark }, ReliefMark { root: Some(Lsn(0)), ..mark }] {
            assert_eq!(schedule.due(changed, start), start);
        }
        let moved = ReliefMark { floor: Lsn(9), ..mark };
        assert_eq!(schedule.due(moved, start), start);
        schedule.ran(moved, start);
        assert_eq!(schedule.due(moved, start), start.saturating_add(Duration::from_secs(1)));
        let published = ReliefMark { root: Some(Lsn(10)), ..moved };
        schedule.ran(published, start);
        assert_eq!(schedule.due(published, start), start.saturating_add(Duration::from_secs(1)));
        assert_eq!(schedule.due(ReliefMark { root: Some(Lsn(11)), ..published }, start), start);
        assert_eq!(schedule.due(moved, start), start);
    }
}
