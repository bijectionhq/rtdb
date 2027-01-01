//! The erases of this node's databases whose ledger entry should have been retired and still stands, for the operator's gauge.

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}, time::Duration};

use bijection_effects::WallClock;
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late;

use late::{Wait, observe, oldest, stands, youngest};

/// The databases that one node tracks at most. Past it the youngest wait is left out, so the oldest age stays right.
const TRACKED: usize = 4096;

/// What the gauges show.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PendingRetirementsReading {
    /// Databases whose next entry waits past its due time. Entries behind it are not counted.
    pub databases: usize,
    /// How long ago the oldest of them was due.
    pub oldest_age: Duration,
}

/// Passive: each collection pass writes the first entry of its database that waits, and the metrics read it.
pub struct PendingRetirements {
    wall: Arc<dyn WallClock>,
    held: Mutex<BTreeMap<Uuid, Wait>>,
}

impl PendingRetirements {
    pub fn new(wall: Arc<dyn WallClock>) -> Self { Self { wall, held: Mutex::new(BTreeMap::new()) } }

    /// Records that the entry of `issuer` at `position`, due at `due`, waits. Answers whether this pass is the first here that
    /// finds it late.
    pub(crate) fn waits(&self, issuer: Uuid, position: u64, due: Timestamp) -> bool {
        let now = self.wall.now().as_micros();
        let mut held = self.held();
        held.retain(|_, entry| stands(*entry, now));
        let before = held.remove(&issuer);
        let Some((found, report)) = observe(before, position, due.0, now) else { return false };
        held.insert(issuer, found);
        Self::trim(&mut held);
        report
    }

    fn trim(held: &mut BTreeMap<Uuid, Wait>) {
        if late::over_capacity(held.len(), TRACKED)
            && let Some((excluded, _)) = held.iter().map(|(id, entry)| (*id, *entry)).reduce(youngest)
        {
            held.remove(&excluded);
        }
    }

    /// Records that a pass left no entry of `issuer` waiting.
    pub(crate) fn settled(&self, issuer: Uuid) { self.held().remove(&issuer); }

    pub fn reading(&self) -> PendingRetirementsReading {
        let now = self.wall.now().as_micros();
        let held = self.held();
        let (databases, micros) = held.values().filter(|entry| stands(**entry, now))
            .fold((0, 0), |(count, prior), entry| (count + 1, oldest(prior, entry.due, now)));
        PendingRetirementsReading { databases, oldest_age: Duration::from_micros(micros) }
    }

    fn held(&self) -> MutexGuard<'_, BTreeMap<Uuid, Wait>> { self.held.lock().unwrap_or_else(PoisonError::into_inner) }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;

    const DUE: Timestamp = Timestamp(1_000);
    const REVIEW_STANDS: Duration = Duration::from_micros(late::REVIEW_STANDS);
    const LATE: Duration = Duration::from_micros(late::LATE);

    fn after(duration: Duration) -> i64 { DUE.0 + i64::try_from(duration.as_micros()).unwrap() }

    fn tracker(now: i64) -> (PendingRetirements, Arc<AtomicI64>) {
        let wall = Arc::new(AtomicI64::new(now));
        (PendingRetirements::new(rtdb_effects::manual::SharedWall::over(Arc::clone(&wall))), wall)
    }

    #[test]
    fn an_entry_counts_from_its_due_time_until_a_pass_leaves_none() {
        let (pending, wall) = tracker(DUE.0);
        let [first, second] = [1, 2].map(Uuid::from_u128);
        pending.waits(first, 8, DUE);
        assert_eq!(pending.reading(), PendingRetirementsReading::default());
        wall.store(after(Duration::from_secs(5)), Ordering::SeqCst);
        pending.waits(first, 8, DUE);
        pending.waits(second, 3, Timestamp(DUE.0 + 1_000_000));
        assert_eq!(pending.reading(), PendingRetirementsReading { databases: 2, oldest_age: Duration::from_secs(5) });
        pending.settled(first);
        assert_eq!(pending.reading(), PendingRetirementsReading { databases: 1, oldest_age: Duration::from_secs(4) });
    }

    #[test]
    fn a_database_that_this_node_no_longer_collects_leaves_the_gauge() {
        let (pending, wall) = tracker(after(Duration::from_secs(1)));
        pending.waits(Uuid::from_u128(1), 8, DUE);
        assert_eq!(pending.reading().databases, 1);
        wall.store(after(Duration::from_secs(1) + REVIEW_STANDS), Ordering::SeqCst);
        assert_eq!(pending.reading(), PendingRetirementsReading::default());
    }

    #[test]
    fn a_late_entry_is_told_once_and_the_next_one_again() {
        let (pending, wall) = tracker(after(LATE) - 1);
        let issuer = Uuid::from_u128(1);
        assert!(!pending.waits(issuer, 8, DUE));
        wall.store(after(LATE), Ordering::SeqCst);
        assert!(pending.waits(issuer, 8, DUE));
        assert!(!pending.waits(issuer, 8, DUE));
        assert!(pending.waits(issuer, 9, DUE));
    }

    #[test]
    fn tied_due_times_evict_the_last_issuer_and_keep_its_peers() {
        let (pending, _) = tracker(after(LATE));
        let prior = Wait { position: 5, due: DUE.0, reviewed: after(LATE) };
        pending.held().extend((1..=TRACKED).map(|id| (Uuid::from_u128(id as u128), prior)));
        assert!(pending.waits(Uuid::from_u128(0), 5, DUE));
        let held = pending.held();
        assert_eq!(held.len(), TRACKED);
        assert!(!held.contains_key(&Uuid::from_u128(TRACKED as u128)));
        assert!(held.contains_key(&Uuid::from_u128(0)));
    }

    #[test]
    fn a_full_gauge_leaves_out_the_youngest() {
        let (pending, _) = tracker(DUE.0 + 1 + TRACKED as i64);
        for id in 0..=TRACKED {
            pending.waits(Uuid::from_u128(id as u128), 8, Timestamp(DUE.0 + id as i64));
        }
        assert_eq!(pending.reading(), PendingRetirementsReading {
            databases: TRACKED, oldest_age: Duration::from_micros(1 + TRACKED as u64),
        });
    }
}
