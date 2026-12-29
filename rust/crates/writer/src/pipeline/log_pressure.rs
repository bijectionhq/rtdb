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

use bijection_effects::Tick;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_log::roll_bytes;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relief_step;
use relief_step::{LoadFacts, quiet_probe_goes, reaches_roll, relieved};
pub(super) use relief_step::Relief;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_pressure_w33_step;

/// The pressure the writer last saw, kept in the seat across the writers it installs.
#[derive(Default)]
pub(super) struct LogPressure {
    noted: Option<Noted>,
    /// The bytes under the active segment, for the log floor and segment base they were counted at.
    sealed: Option<(Lsn, Lsn, u64)>,
}

impl LogPressure {
    /// The retained bytes of `state` below `base`, counted once for each log floor and base.
    fn bytes_below(&mut self, state: &super::Committed, base: Lsn) -> u64 {
        let cached = self.sealed.and_then(|(floor, at, below)| {
            relief_step::cached_below(floor.0, at.0, below, state.floor.0, base.0)
        });
        if let Some(below) = cached { return below; }
        let below = state.retained_below(base);
        self.sealed = Some((state.floor, base, below));
        below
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

impl LogLoad {
    /// The facts of the relief decision. Below a sixteenth of the quota this database is not what fills it: an append too
    /// large for the free part was refused, and stays refused.
    fn facts(&self) -> LoadFacts {
        let threshold = self.quota.map(roll_bytes);
        LoadFacts {
            work: self.work, sealed: self.sealed, cut: self.cut, live: self.live, flushed: self.flushed,
            crowded: self.crowded, noted: self.noted,
            full: reaches_roll(self.segment, threshold),
            share: relief_step::has_share(self.segment, self.quota),
            heavy: reaches_roll(self.retained, threshold),
        }
    }

    /// The next step, or `None` when the log needs none.
    fn relief(&self, after_cut: bool) -> Option<Relief> { relief_step::projected_relief(self.facts(), after_cut) }

    /// Nothing is left that this writer could release.
    #[cfg(test)]
    fn exhausted(&self) -> bool { relief_step::exhausted(self.facts()) }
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
        let place = |m: ReliefMark| (m.segment.0, m.floor.0, m.root.map(|at| at.0));
        relief_step::retry_run(run, run.mark.step == mark.step, place(run.mark), place(mark))
    }
}

impl super::WriterCore {
    /// Whether the keepers of this writer's segment last answered that too few of them have space left.
    pub(super) fn log_crowded(&self) -> bool { self.db_log.seat().is_some_and(|seat| seat.writer.crowded()) }

    /// Records that an append was refused for want of log space. Answers whether that is news.
    pub(super) fn note_log_pressure(&mut self) -> bool {
        let Some(state) = self.seat.phase.prefix() else { return false };
        let (noted, fresh) = relief_step::first_pressure(
            self.seat.log_pressure.noted, Noted { head: state.head, retained: state.retained_bytes() },
        );
        self.seat.log_pressure.noted = Some(noted);
        fresh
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
        let segment = relief_step::segment_bytes(retained, pressure.bytes_below(state, base));
        let watched = relief_step::watches_segment(pressure.noted.is_some(), segment, quota.map(roll_bytes));
        let mut load = LogLoad {
            quota, retained, segment,
            work: watched && state.holds_work_from(base),
            sealed: !stand.tail.is_empty(),
            cut: state.cut.is_some(),
            live: state.transactions.head().live().latest_completed_tx().is_some(),
            flushed: relief_step::pressure_flushed(
                pressure.noted.map(|noted| noted.head.0),
                state.newest_root().map(|root| root.root_publish.through.0),
            ),
            crowded,
            noted: pressure.noted.is_some(),
        };
        if pressure.noted.is_some_and(|noted| relieved(noted.retained, retained, load.facts())) {
            pressure.noted = None;
            load.noted = false;
        }
        Some(load)
    }

    /// The next relief step at a settled prefix, judged as if a pending cut had published when `after_cut`.
    pub(super) fn log_relief(&mut self, after_cut: bool) -> Option<ReliefMark> {
        self.settled_prefix().ok()?;
        let load = self.log_load()?;
        let step = log_pressure_w33_step::asked_step(load.relief(after_cut), self.evidence_unmeasured())?;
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
        let sealed = !stand.tail.is_empty();
        let active_work = !sealed && self.seat.phase.prefix()?.holds_work_from(stand.segment.genesis.base);
        let releasable = relief_step::quiet_work(sealed, active_work);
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
        self.log_relief(true).is_some_and(|mark| relief_step::roll_ready(mark.step, schedule.due(mark, now) <= now))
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
    fn early_roll_keeps_the_share_boundary_and_live_rows_across_a_pending_cut() {
        let load = LogLoad { quota: Some(160), retained: 10, segment: 10, noted: true, cut: true, ..CALM };
        assert_eq!(load.relief(false), Some(Relief::Publish));
        assert_eq!(load.relief(true), Some(Relief::Roll));
        assert_eq!(LogLoad { flushed: false, ..load }.relief(true), Some(Relief::Cut));
        assert_eq!(LogLoad { segment: 9, ..load }.relief(true), None);
        assert!(!relief_step::pressure_flushed(Some(7), None));
        assert!(!relief_step::pressure_flushed(Some(7), Some(6)));
        assert!(relief_step::pressure_flushed(Some(7), Some(7)));
        assert!(relief_step::pressure_flushed(None, None));
        assert!(!relief_step::has_share(0, Some(1)));
        assert!(relief_step::has_share(1, Some(1)));
        assert!(relief_step::has_share(0, None));
    }

    #[test]
    fn a_roll_or_drop_invalidates_the_sealed_count_before_watching_the_active_segment() {
        let saved = |floor, base| relief_step::cached_below(1, 5, 40, floor, base);
        assert_eq!(saved(1, 5), Some(40));
        assert_eq!(saved(2, 5), None);
        assert_eq!(saved(1, 6), None);
        assert_eq!(relief_step::cached_below(5, 5, 0, 5, 5), Some(0));
        let segment = relief_step::segment_bytes(50, saved(1, 5).unwrap());
        assert!(!relief_step::watches_segment(false, segment, Some(11)));
        assert!(relief_step::watches_segment(false, segment, Some(10)));
        assert!(!relief_step::watches_segment(false, segment, None));
        assert!(relief_step::watches_segment(true, segment, None));
    }

    #[test]
    fn a_segment_rolls_by_its_own_bytes_once_no_cut_is_pending() {
        assert_eq!(relief_step::segment_bytes(5, 6), 0);
        assert!(!reaches_roll(relief_step::segment_bytes(10, 7), Some(4)));
        assert!(reaches_roll(relief_step::segment_bytes(10, 6), Some(4)));
        let below = LogLoad { retained: (1 << 18) - 1, segment: (1 << 18) - 1, ..CALM };
        assert_eq!(below.relief(false), None);
        let due = LogLoad { retained: 1 << 18, segment: 1 << 18, ..CALM };
        assert_eq!(due.relief(false), Some(Relief::Roll));
        assert_eq!(LogLoad { cut: true, ..due }.relief(false), Some(Relief::Publish));
        assert_eq!(LogLoad { sealed: true, ..due }.relief(false), Some(Relief::Roll), "a held segment does not stop the next from ending");
        assert_eq!(LogLoad { quota: None, ..due }.relief(false), None);
    }

    #[test]
    fn a_segment_of_upkeep_never_rolls_however_small_the_quota() {
        for crowded in [false, true] {
            for noted in [false, true] {
                let load = LogLoad { quota: Some(1), retained: 900, segment: 900, work: false, crowded, noted, ..CALM };
                assert_ne!(load.relief(false), Some(Relief::Roll), "{load:?}");
            }
        }
    }

    #[test]
    fn both_causes_of_pressure_publish_before_they_roll_and_drop_after() {
        for (crowded, noted) in [(true, true), (false, true)] {
            let mut load = LogLoad { retained: 1 << 17, segment: 1 << 17, flushed: false, crowded, noted, ..CALM };
            assert_eq!(load.relief(false), Some(Relief::Cut));
            load.cut = true;
            assert_eq!(load.relief(false), Some(Relief::Publish));
            load = LogLoad { cut: false, live: false, flushed: true, ..load };
            assert_eq!(load.relief(false), Some(Relief::Roll));
            load = LogLoad { sealed: true, cut: true, segment: 200, work: false, ..load };
            assert_eq!(load.relief(false), Some(Relief::Publish));
            load.cut = false;
            assert_eq!(load.relief(false), Some(Relief::Drop));
            load = LogLoad { sealed: false, retained: 200, ..load };
            assert_eq!(load.relief(false), crowded.then_some(Relief::Probe));
            assert!(load.exhausted());
        }
    }

    #[test]
    fn a_held_segment_is_retried_and_never_answered_with_an_early_roll() {
        let held = LogLoad { retained: 1 << 19, segment: 1 << 17, sealed: true, noted: true, ..CALM };
        assert_eq!(held.relief(false), Some(Relief::Drop));
        assert_eq!(LogLoad { crowded: true, ..held }.relief(false), Some(Relief::Drop));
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
        for changed in [
            ReliefMark { step: Relief::Roll, ..mark },
            ReliefMark { segment: Lsn(10), ..mark },
            ReliefMark { root: Some(Lsn(0)), ..mark },
        ] {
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
        assert!(!relief_step::roll_ready(Relief::Roll, false));
        assert!(!relief_step::roll_ready(Relief::Publish, true));
        assert!(relief_step::roll_ready(Relief::Roll, true));
    }
}
