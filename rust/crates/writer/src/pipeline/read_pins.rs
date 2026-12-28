//! The reads a database's retention is held for (SHARD-v2 ix-interface 2).
//!
//! A [`ReadPins`] counts the pins readers hold on one database's retention, each at a version and the system time it
//! reads at. The database's flush consults it for its history floor (`reader_lease_floor`) and its compaction
//! horizon, the same two floors a stored history pin lowers (`oldest_pin`), so what a pinned cut reads between its
//! phases is neither compacted nor retired. A shard holds one in its [`super::ShardProgress`]; a database of one
//! shard holds one in its writer core. Pins are in memory: they bound what this writer drops, never what replay
//! folds, so a lower floor is always a state replay accepts.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pin_step;
use pin_step::{Held, earlier, join, leave};

/// The pins held on one database's retention, with how many hold each version and the lowest system time among them.
#[derive(Debug, Default)]
pub struct ReadPins {
    held: std::sync::Mutex<BTreeMap<Version, Held>>,
}

impl ReadPins {
    /// Holds retention at `at`, a read of system time `time` (the lowest time the read may need), until the returned pin
    /// drops.
    pub fn pin(self: &Arc<Self>, at: Version, time: Timestamp) -> ReadPin {
        let mut held = self.lock();
        let joined = join(held.get(&at).copied(), time.0);
        held.insert(at, joined);
        drop(held);
        ReadPin { pins: Arc::clone(self), at, time }
    }

    /// The lowest version any pin holds, `None` while none does.
    pub fn floor(&self) -> Option<Version> { self.lock().keys().next().copied() }

    /// The lowest system time any pin holds, `None` while none does: the history floor and the compaction horizon stay at
    /// or below it.
    pub fn floor_time(&self) -> Option<Timestamp> { self.lock().values().map(|held| held.time).reduce(earlier).map(Timestamp) }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<Version, Held>> {
        self.held.lock().unwrap_or_else(|error| error.into_inner())
    }
}

/// A reader's hold on a database's retention at one version (SHARD-v2 ix-interface 2): while it lives, the database's own
/// log is not trimmed and its history is not flushed or compacted away below the pinned version, so a read in two
/// phases cannot straddle a trim. It releases when it drops.
#[must_use]
#[derive(Debug)]
pub struct ReadPin {
    pins: Arc<ReadPins>,
    at: Version,
    time: Timestamp,
}

impl ReadPin {
    /// The version this pin holds.
    pub fn at(&self) -> Version { self.at }

    /// The system time this pin holds.
    pub fn time(&self) -> Timestamp { self.time }
}

impl Drop for ReadPin {
    fn drop(&mut self) {
        let mut held = self.pins.lock();
        match held.get(&self.at).copied().and_then(leave) {
            Some(left) => { held.insert(self.at, left); }
            None => { held.remove(&self.at); }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_earliest_time_can_belong_to_a_later_version() {
        let pins = Arc::new(ReadPins::default());
        let first = pins.pin(Version(1), Timestamp(i64::MAX));
        let high = pins.pin(Version(2), Timestamp(10));
        let low = pins.pin(Version(2), Timestamp(i64::MIN));
        assert_eq!((pins.floor(), pins.floor_time()), (Some(Version(1)), Some(Timestamp(i64::MIN))));
        drop(low);
        assert_eq!(pins.floor_time(), Some(Timestamp(i64::MIN)));
        drop(high);
        assert_eq!(pins.floor_time(), Some(Timestamp(i64::MAX)));
        drop(first);
        assert_eq!(pins.floor_time(), None);
    }

    #[test]
    fn a_pin_holds_its_version_and_time_until_it_drops_and_the_floors_rise_to_the_next() {
        let pins = Arc::new(ReadPins::default());
        assert_eq!((pins.floor(), pins.floor_time()), (None, None));
        let low = pins.pin(Version(4), Timestamp(40));
        let again = pins.pin(Version(4), Timestamp(30));
        let high = pins.pin(Version(9), Timestamp(90));
        assert_eq!((pins.floor(), pins.floor_time()), (Some(Version(4)), Some(Timestamp(30))));
        drop(low);
        assert_eq!(pins.floor(), Some(Version(4)), "a second pin at the same version still holds it");
        drop(again);
        assert_eq!((pins.floor(), pins.floor_time()), (Some(Version(9)), Some(Timestamp(90))));
        drop(high);
        assert_eq!((pins.floor(), pins.floor_time()), (None, None));
    }
}
