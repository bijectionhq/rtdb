//! The erases of this node's databases whose ledger entry should have been retired and still stands, for the operator's gauge.

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}, time::Duration};

use logkeeper_contract::effects::WallClock;
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// How long a review counts. A pending collection comes again after minutes, so a database that moved to another node, or
/// that ended, leaves this gauge by it.
const REVIEW_STANDS: Duration = Duration::from_secs(60 * 60);

/// From which age a node logs the entry, once.
const LATE: Duration = Duration::from_secs(24 * 60 * 60);

/// The databases that one node tracks at most. Past it the youngest wait is left out, so the oldest age stays right.
const TRACKED: usize = 4096;

struct Held {
    position: u64,
    due_micros: i64,
    reviewed_micros: i64,
}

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
    held: Mutex<BTreeMap<Uuid, Held>>,
}

impl PendingRetirements {
    pub fn new(wall: Arc<dyn WallClock>) -> Self { Self { wall, held: Mutex::new(BTreeMap::new()) } }

    /// Records that the entry of `issuer` at `position`, due at `due`, waits. Answers whether this pass is the first here that
    /// finds it late.
    pub(crate) fn waits(&self, issuer: Uuid, position: u64, due: Timestamp) -> bool {
        let now = self.wall.now().as_micros();
        let mut held = self.held();
        held.retain(|_, entry| stands(entry, now));
        let before = held.remove(&issuer);
        if now <= due.0 { return false; }
        let told = before.is_some_and(|entry| entry.position == position && late(entry.due_micros, entry.reviewed_micros));
        held.insert(issuer, Held { position, due_micros: due.0, reviewed_micros: now });
        if held.len() > TRACKED
            && let Some(youngest) = held.iter().max_by_key(|(_, entry)| entry.due_micros).map(|(issuer, _)| *issuer)
        {
            held.remove(&youngest);
        }
        late(due.0, now) && !told
    }

    /// Records that a pass left no entry of `issuer` waiting.
    pub(crate) fn settled(&self, issuer: Uuid) { self.held().remove(&issuer); }

    pub fn reading(&self) -> PendingRetirementsReading {
        let now = self.wall.now().as_micros();
        let held = self.held();
        held.values().filter(|entry| stands(entry, now)).fold(PendingRetirementsReading::default(), |reading, entry| {
            PendingRetirementsReading { databases: reading.databases + 1, oldest_age: reading.oldest_age.max(since(entry.due_micros, now)) }
        })
    }

    fn held(&self) -> MutexGuard<'_, BTreeMap<Uuid, Held>> { self.held.lock().unwrap_or_else(PoisonError::into_inner) }
}

fn since(earlier: i64, now: i64) -> Duration { Duration::from_micros(u64::try_from(now.saturating_sub(earlier)).unwrap_or(0)) }

fn stands(entry: &Held, now: i64) -> bool { since(entry.reviewed_micros, now) < REVIEW_STANDS }

fn late(due: i64, now: i64) -> bool { since(due, now) >= LATE }

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;

    const DUE: Timestamp = Timestamp(1_000);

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
