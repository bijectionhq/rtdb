//! How far this host's wall clock is from the keepers' time (premise X-19), and how far past the last known instant a time
//! may lie that this process takes.

use std::{sync::{Arc, atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering}}, time::Duration};

use logkeeper_contract::{OnlineBounds, effects::WallClock};

use crate::signed_time::witness_step::{self, Taken};

/// The most that a time may lie past the last known instant: the step that a keeper's own clock may take between two
/// signatures, and that Logkeeper allows between the answers of one round.
pub(crate) const TIME_LIMIT_US: u64 = logkeeper_contract::MAX_WITNESS_STEP.as_micros() as u64;

/// No round was measured yet.
const UNREAD: i64 = -1;

/// The certain part of the gap at the last verified keeper round of this process. The width of a round and the keepers'
/// own error bounds are not counted, so a small gap can stay unseen and a gap that is told exists, if X-7 holds.
pub struct WallGap {
    wall: Arc<dyn WallClock>,
    behind_us: AtomicI64,
    ahead_us: AtomicI64,
    known: parking_lot::Mutex<Option<Known>>,
    refusing: AtomicBool,
    beyond_reach: AtomicU64,
    clock_behind: AtomicU64,
}

/// An instant that had passed by `since`, read on the clock that counts through a suspend: the lower end of the last
/// verified round, which at most one wrong keeper cannot raise. Two wrong keepers that agree and move less than the limit
/// from round to round are not noticed: each round that is taken becomes the next one's reference.
#[derive(Clone, Copy)]
struct Known {
    at_us: i64,
    since: Duration,
}

impl Known {
    /// The instant that has passed by `now`. The wait is taken at the most that this host's clock rate allows, so a slow one
    /// refuses no true time.
    fn carried(self, now: Duration, rate_ppm: u32) -> i64 {
        let waited = u64::try_from(now.saturating_sub(self.since).as_micros()).unwrap_or(u64::MAX);
        witness_step::carried(self.at_us, logkeeper_contract::rate_max_elapsed_us(waited, rate_ppm).unwrap_or(u64::MAX))
    }
}

/// The least error of the wall clock that explains one round, in microseconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WallError {
    pub behind_us: i64,
    pub ahead_us: i64,
}

impl WallGap {
    pub fn new(wall: Arc<dyn WallClock>) -> Self {
        Self {
            wall, behind_us: AtomicI64::new(UNREAD), ahead_us: AtomicI64::new(UNREAD),
            known: parking_lot::Mutex::new(None), refusing: AtomicBool::new(false), beyond_reach: AtomicU64::new(0), clock_behind: AtomicU64::new(0),
        }
    }

    /// Whether the upper end `told` of a verified round may become a commit time at `now`. The first round of a process is held
    /// against this host's wall clock, each later one against the round before it and the wait since then.
    pub(crate) fn take(&self, told: Option<OnlineBounds>, now: Duration, rate_ppm: u32) -> Taken {
        let mut known = self.known.lock();
        let passed = known.map_or_else(|| self.wall.now().as_micros(), |known| known.carried(now, rate_ppm));
        let taken = witness_step::taken(told.map(|round| round.latest_begin_us()), passed, TIME_LIMIT_US);
        match (taken, told) {
            (Taken::Time, Some(round)) => {
                *known = Some(Known { at_us: round.earliest_end_us(), since: now });
                self.refusing.store(false, Ordering::Relaxed);
            }
            // The callers ask again, so only the first refusal of a run is logged.
            (Taken::Beyond { .. }, Some(_)) if self.refusing.swap(true, Ordering::Relaxed) => {
                self.beyond_reach.fetch_add(1, Ordering::Relaxed);
            }
            (Taken::Beyond { reach }, Some(round)) => {
                self.beyond_reach.fetch_add(1, Ordering::Relaxed);
                tracing::error!(target: "rtdb::incident", code = crate::errors::BEYOND_REACH.name,
                    told_us = round.latest_begin_us(), reach_us = reach, first = known.is_none(),
                    "The keepers agree on a time that no right clock can tell. No time is taken from them. \
                     Compare the clocks of the keepers and of this node");
            }
            _ => {}
        }
        taken
    }

    /// Whether an append may take the time `at_us`, which this host's own clock proposes, at `now`. Before the first round of
    /// the process nothing vouches for that clock.
    pub(crate) fn reaches(&self, at_us: i64, now: Option<Duration>, rate_ppm: u32) -> bool {
        let (Some(known), Some(now)) = (*self.known.lock(), now) else { return false };
        matches!(witness_step::taken(Some(at_us), known.carried(now, rate_ppm), TIME_LIMIT_US), Taken::Time)
    }

    /// The time that ends a turn, where this host's wall clock reads `wall_us` at `now`: the wall while it lies within reach
    /// of the last known instant, and that instant after it left. Before the first round of the process nothing contradicts
    /// the wall, so it counts.
    pub(crate) fn vouched(&self, wall_us: i64, now: Option<Duration>, rate_ppm: u32) -> i64 {
        let (Some(known), Some(now)) = (*self.known.lock(), now) else { return wall_us };
        witness_step::vouched(wall_us, known.carried(now, rate_ppm), TIME_LIMIT_US)
    }

    /// How many rounds told a time beyond reach.
    pub fn beyond_reach(&self) -> u64 { self.beyond_reach.load(Ordering::Relaxed) }

    /// How many rounds found this host's wall clock so far behind that its writes no longer take their time from it.
    pub fn clock_behind(&self) -> u64 { self.clock_behind.load(Ordering::Relaxed) }

    /// The wall reading to take before a round starts.
    pub(crate) fn begin(&self) -> i64 { self.wall.now().as_micros() }

    /// Compares the clock with a round that started after `begun` was read and has ended.
    pub(crate) fn end(&self, begun: i64, round: OnlineBounds) {
        let span = round.real_time();
        let error = wall_error(begun, self.wall.now().as_micros(), span.earliest_end_us, span.latest_begin_us);
        let far = |behind_us: i64| behind_us > TIME_LIMIT_US as i64;
        let before = self.behind_us.swap(error.behind_us, Ordering::Relaxed);
        if far(error.behind_us) {
            self.clock_behind.fetch_add(1, Ordering::Relaxed);
            // Every write asks for a round then, so only the first round of a run is logged.
            if !far(before) {
                tracing::error!(target: "rtdb::incident", code = "rtdb.clock/node-behind", behind_us = error.behind_us,
                    "This node's clock is behind the keepers' time. Every write here asks the keepers for its time first, \
                     so writes are slower until the clock is repaired");
            }
        }
        self.ahead_us.store(error.ahead_us, Ordering::Relaxed);
    }

    /// The gap at the last round, or `None` before the first.
    pub fn reading(&self) -> Option<WallError> {
        let (behind_us, ahead_us) = (self.behind_us.load(Ordering::Relaxed), self.ahead_us.load(Ordering::Relaxed));
        (behind_us != UNREAD && ahead_us != UNREAD).then_some(WallError { behind_us, ahead_us })
    }
}

/// The round ended at `earliest_end` or later, so a clock that reads less after it is behind. It began at `latest_begin`
/// or earlier, so a clock that read more before it is ahead.
fn wall_error(before: i64, after: i64, earliest_end: i64, latest_begin: i64) -> WallError {
    WallError {
        behind_us: earliest_end.saturating_sub(after).max(0),
        ahead_us: before.saturating_sub(latest_begin).max(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round(at_us: i64) -> OnlineBounds {
        logkeeper_contract::quorum_online_bounds(&[at_us; 3], 1, 0, logkeeper_contract::ClockBounds::EXACT).unwrap()
    }

    #[test]
    fn a_time_past_the_limit_is_an_incident_and_moves_nothing() {
        const LIMIT: i64 = TIME_LIMIT_US as i64;
        const START: i64 = 1_800_000_000_000_000;
        const YEARS: i64 = 2 * 365 * 86_400 * 1_000_000;
        let gap = WallGap::new(rtdb_effects::manual::FixedWall::at_micros(START));
        let at = Duration::from_secs;
        assert!(!gap.reaches(START, Some(at(1)), 0), "no round vouches for this host's clock yet");
        assert_eq!(gap.vouched(START + YEARS, Some(at(1)), 0), START + YEARS, "and none contradicts it");

        // Two keepers agree on a time years ahead, before any round of this process and after one.
        assert_eq!(gap.take(Some(round(START + YEARS)), at(1), 0), Taken::Beyond { reach: START + LIMIT });
        assert_eq!(gap.take(Some(round(START)), at(1), 0), Taken::Time);
        assert_eq!(gap.take(Some(round(START + YEARS)), at(2), 0), Taken::Beyond { reach: START + 1_000_000 + LIMIT });
        assert_eq!(gap.beyond_reach(), 2);

        // This host's own clock is held to the same limit, and time that passed counts.
        assert!(gap.reaches(START + 1_000_000 + LIMIT, Some(at(2)), 0));
        assert!(!gap.reaches(START + 1_000_001 + LIMIT, Some(at(2)), 0));
        assert!(!gap.reaches(START, None, 0));

        // A turn ends by the wall within the limit, and by the keepers' instant once the wall left it.
        assert_eq!(gap.vouched(START + 1_000_000 + LIMIT, Some(at(2)), 0), START + 1_000_000 + LIMIT);
        assert_eq!(gap.vouched(START + YEARS, Some(at(2)), 0), START + 1_000_000);
        assert_eq!(gap.take(Some(round(START + 86_400_000_000)), at(86_401), 0), Taken::Time);

        // A refused round tells nothing and is no incident.
        assert_eq!(gap.take(None, at(86_401), 0), Taken::Unknown);
        assert_eq!(gap.beyond_reach(), 2);
    }

    #[test]
    fn a_clock_far_behind_is_told_by_name() {
        let gap = WallGap::new(rtdb_effects::manual::FixedWall::at_micros(0));
        gap.end(0, round(TIME_LIMIT_US as i64));
        assert_eq!(gap.clock_behind(), 0);
        gap.end(0, round(TIME_LIMIT_US as i64 + 1));
        assert_eq!(gap.clock_behind(), 1);
    }

    #[test]
    fn only_a_gap_that_the_round_cannot_explain_is_told() {
        assert_eq!(wall_error(100, 120, 90, 130), WallError { behind_us: 0, ahead_us: 0 });
        assert_eq!(wall_error(100, 120, 700, 740), WallError { behind_us: 580, ahead_us: 0 });
        assert_eq!(wall_error(900, 920, 700, 740), WallError { behind_us: 0, ahead_us: 160 });
    }
}
