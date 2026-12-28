//! How fast a database's physical removal really goes, and when its operator is told that it is behind.
//!
//! The projection that throttles writes assumes the configured `rewrite_throughput`. A node that rewrites slower would learn
//! that it is late only near the deadline. So each planning round compares the files that still owe a rewrite with those of
//! the round before: the bytes of the files that are gone, over the time in which any was owed, is the measured rate. It counts everything
//! that a removal waits for: workers, merges, publication and planning. The measured rate only warns. Refusing writes stays with
//! the configured rate, because a slow hour must not stop a database.

#[path = "removal_pace_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removal_pace_step;

use std::{collections::BTreeMap, sync::{Mutex, MutexGuard, PoisonError}, time::Duration};

use bijection_effects::Tick;
use rtdb_storage_encoding::object::ObjectName;
use uuid::Uuid;

use super::standing_step::measured_rate;
use crate::{failure::RemovalState, unit_purge::UnitHits};

/// A rate is measured over at least this many removed bytes, because a few small files measure only the pace of planning.
const SAMPLE_BYTES: u64 = 64 << 20;

/// A rate is measured after this time however little was removed, so a removal that stands still is seen.
const SAMPLE_TIME: Duration = Duration::from_secs(24 * 60 * 60);

/// How often a standing that lasts is reported, so that its counter keeps rising for as long as it does.
const REPEAT: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Pace {
    /// The bytes of each file that the last round found owed, and when that was.
    owed: BTreeMap<ObjectName, u64>,
    seen_at: Option<Tick>,
    removed: u64,
    spent: Duration,
    /// Bytes for each second, of the last whole sample.
    rate: Option<u64>,
    /// Whether that sample ended by time and not by bytes.
    stalled: bool,
    reported: Option<(RemovalState, Tick)>,
}

impl Pace {
    fn observe(&mut self, hits: &UnitHits, now: Tick) {
        if let Some(at) = removal_pace_step::timed_since(self.seen_at, !self.owed.is_empty()) {
            self.spent = self.spent.saturating_add(now.saturating_duration_since(at));
            let removed = self.owed.iter().map(|(file, bytes)| {
                removal_pace_step::removed_bytes(*bytes, hits.get(file).is_some())
            }).sum();
            self.removed = removal_pace_step::accumulate(self.removed, removed);
        }
        self.owed = hits.iter().map(|(file, hit)| (*file, hit.bytes)).collect();
        self.seen_at = Some(now);
    }

    fn sample_rate(&mut self, empty: bool) -> Option<u64> {
        if removal_pace_step::sample(self.removed, SAMPLE_BYTES, !self.spent.is_zero(), self.spent >= SAMPLE_TIME) {
            let micros = removal_pace_step::sample_micros(self.spent.as_micros());
            self.rate = Some(measured_rate(self.removed, micros));
            self.stalled = removal_pace_step::stalled(self.removed, SAMPLE_BYTES);
            (self.removed, self.spent) = (0, Duration::ZERO);
        }
        (self.rate, self.stalled) = removal_pace_step::keep_rate(self.rate, self.stalled, empty);
        self.rate
    }
}

/// Active: the removal pace of each database that this process plans.
#[derive(Default)]
pub(super) struct RemovalPaces(Mutex<BTreeMap<Uuid, Pace>>);

impl RemovalPaces {
    fn paces(&self) -> MutexGuard<'_, BTreeMap<Uuid, Pace>> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Takes in the files that a planning round at `now` found owed, and gives the measured rate in bytes for each second,
    /// once there is one.
    pub(super) fn note(&self, database: Uuid, hits: &UnitHits, now: Tick) -> Option<u64> {
        let mut paces = self.paces();
        let empty = hits.is_empty();
        if !removal_pace_step::track(empty, paces.contains_key(&database)) { return None; }
        let pace = paces.entry(database).or_default();
        pace.observe(hits, now);
        pace.sample_rate(empty)
    }

    /// Whether `state` is told now: when it begins, when it changes and at an interval while it lasts. `None` ends it.
    pub(super) fn tells(&self, database: Uuid, state: Option<RemovalState>, now: Tick) -> bool {
        let mut paces = self.paces();
        let Some(state) = state else {
            if let Some(pace) = paces.get_mut(&database) { pace.reported = None; }
            return false;
        };
        let pace = paces.entry(database).or_default();
        let previous = pace.reported.map(|(told, at)| (told == state, now < at.saturating_add(REPEAT)));
        if !removal_pace_step::report(previous) { return false; }
        pace.reported = Some((state, now));
        true
    }
}

#[cfg(test)]
mod tests {
    use bijection_effects::Monotonic as _;
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::unit_purge::Hit;

    const DATABASE: Uuid = Uuid::from_u128(1);

    fn owed(files: impl IntoIterator<Item = (u64, u64)>) -> UnitHits {
        UnitHits::of(files.into_iter().map(|(seq, bytes)| (seq, Hit { rewrite_deadline: Timestamp(1), erase_by: Timestamp(2), bytes })))
    }

    fn start() -> Tick { rtdb_effects::system::monotonic().now() }

    #[test]
    fn the_rate_is_the_removed_bytes_over_the_time_in_which_a_removal_was_owed() {
        let (paces, start) = (RemovalPaces::default(), start());
        let at = |seconds| start.saturating_add(Duration::from_secs(seconds));
        assert_eq!(paces.note(DATABASE, &owed([(1, SAMPLE_BYTES), (2, SAMPLE_BYTES)]), at(0)), None);
        assert_eq!(paces.note(DATABASE, &owed([(1, SAMPLE_BYTES), (2, SAMPLE_BYTES)]), at(32)), None, "nothing is gone yet");
        assert_eq!(paces.note(DATABASE, &owed([(2, SAMPLE_BYTES)]), at(64)), Some(1 << 20));
        assert_eq!(paces.note(DATABASE, &owed([]), at(65)), Some(64 << 20), "each whole sample replaces the one before");
        assert_eq!(paces.note(DATABASE, &owed([(3, SAMPLE_BYTES)]), at(10_000)), Some(64 << 20), "time in which nothing was owed does not count");
        assert_eq!(paces.note(DATABASE, &owed([]), at(10_002)), Some(32 << 20));
    }

    #[test]
    fn small_files_measure_nothing_and_a_removal_that_stands_still_for_a_day_measures_zero() {
        let (paces, start) = (RemovalPaces::default(), start());
        paces.note(DATABASE, &owed([(1, 1_000), (2, 1_000)]), start);
        assert_eq!(paces.note(DATABASE, &owed([(2, 1_000)]), start.saturating_add(Duration::from_secs(3_600))), None);
        let day = start.saturating_add(SAMPLE_TIME);
        assert_eq!(paces.note(DATABASE, &owed([(2, 1_000)]), day), Some(0));
        assert_eq!(paces.note(DATABASE, &owed([]), day.saturating_add(REPEAT)), None, "a removal that is over holds up no later one");
    }

    #[test]
    fn a_standing_is_told_when_it_begins_when_it_changes_and_each_minute() {
        let (paces, start) = (RemovalPaces::default(), start());
        let at = |seconds| start.saturating_add(Duration::from_secs(seconds));
        let (late, refused) = (Some(RemovalState::Late), Some(RemovalState::WritesRefused));
        assert!(paces.tells(DATABASE, late, at(0)));
        assert!(!paces.tells(DATABASE, late, at(59)));
        assert!(paces.tells(DATABASE, refused, at(59)));
        assert!(!paces.tells(DATABASE, refused, at(60)));
        assert!(paces.tells(DATABASE, refused, at(119)));
        assert!(!paces.tells(DATABASE, None, at(120)));
        assert!(paces.tells(DATABASE, refused, at(121)), "one that comes back is new");
    }
}
