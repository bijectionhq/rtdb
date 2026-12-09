//! Node residency Monitor registry (`Residency`) and per-database Monitor (`Tenancy`)
//! (Pass C §1.3, §2, §3.2, T18, I05-05, I02-11).
//!
//! Each database on a node has at most one [`Tenancy`] Monitor holding:
//! - one sealed [`TenancyState`] value swapped whole (`Waking | Held | Parking | Released`), and
//! - the database's single async turn lock (`tokio::sync::Mutex<()>`).
//!
//! There are no separate `held` and `turns` side maps and no `hold_turn`.

use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use parking_lot::Mutex;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Overload, Result};
use rtdb_writer::SeatGrant;

use crate::database_handle::DatabaseHandle;
use crate::lifecycle::seats::SeatKind;

/// Admission dimensions owned by [`Residency`] (replacing `OverloadCause` for node residency).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResidencyOverload {
    AwakeState,
    WakesInFlight,
}

impl ResidencyOverload {
    pub const fn dimension(self) -> &'static str {
        match self {
            Self::AwakeState => "awake-state",
            Self::WakesInFlight => "wakes-in-flight",
        }
    }

    pub const fn overload(self) -> Overload {
        match self {
            Self::AwakeState => Overload::AwakeState,
            Self::WakesInFlight => Overload::WakesInFlight,
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::AwakeState => self.into_anomaly_with("This node's awake database residency limit is reached; retry"),
            Self::WakesInFlight => self.into_anomaly_with("This node's concurrent wake limit is reached; retry"),
        }
    }

    pub fn into_anomaly_with(self, message: impl Into<String>) -> Anomaly {
        Anomaly::overloaded(self.overload(), message)
    }
}

/// What a seat opened its writer on: the segment its seal installed, that segment's feed key, and whether fenced
/// segments lie below it (a roll, a failover or a move), which its first flush covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    pub segment: u128,
    pub feed_key: Vec<u8>,
    pub rolled: bool,
}

/// A writer seated on this node: the head version its seal installed, the grant it opened under, what it opened
/// on, and what the seat is for.
#[derive(Clone)]
pub struct Seated {
    pub seat_version: u64,
    pub grant: SeatGrant,
    pub writer: Arc<DatabaseHandle>,
    pub opened: Opened,
    /// [`SeatKind::Erasure`] only for a transient erase-only seat while `Suspended` (Amendment 8).
    pub kind: SeatKind,
}

impl Seated {
    pub fn transient_erase(&self) -> bool { matches!(self.kind, SeatKind::Erasure) }
}

/// Sealed per-database tenancy state swapped whole inside [`Tenancy`].
#[derive(Clone)]
pub enum TenancyState {
    Waking {
        expected_version: u64,
    },
    Held(Seated),
    Parking {
        seat_version: u64,
    },
    Released,
}

impl std::fmt::Debug for TenancyState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Waking { expected_version } => f.debug_struct("Waking").field("expected_version", expected_version).finish(),
            Self::Held(Seated { seat_version, grant, opened, kind, .. }) => f
                .debug_struct("Held")
                .field("seat_version", seat_version)
                .field("grant", grant)
                .field("opened", opened)
                .field("kind", kind)
                .finish(),
            Self::Parking { seat_version } => f.debug_struct("Parking").field("seat_version", seat_version).finish(),
            Self::Released => f.write_str("Released"),
        }
    }
}

/// Per-database Monitor holding one sealed [`TenancyState`] swapped whole plus the database's
/// sole async lifecycle turn.
pub struct Tenancy {
    db: Db,
    state: Mutex<TenancyState>,
    turn: Arc<tokio::sync::Mutex<()>>,
}

impl Tenancy {
    pub fn new(db: Db, initial: TenancyState) -> Self {
        Self { db, state: Mutex::new(initial), turn: Arc::new(tokio::sync::Mutex::new(())) }
    }

    pub const fn db(&self) -> Db { self.db }

    /// Acquires the database's sole turn lock.
    pub async fn lock_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.turn).lock_owned().await
    }

    /// Atomically swaps the whole [`TenancyState`] value and returns the prior state.
    pub fn swap_state(&self, next: TenancyState) -> TenancyState {
        std::mem::replace(&mut *self.state.lock(), next)
    }

    /// Reads a snapshot of the current [`TenancyState`].
    pub fn state(&self) -> TenancyState {
        self.state.lock().clone()
    }

    /// The seated writer iff currently [`TenancyState::Held`].
    pub fn held(&self) -> Option<Seated> {
        match &*self.state.lock() {
            TenancyState::Held(seated) => Some(seated.clone()),
            _ => None,
        }
    }

    pub fn is_released(&self) -> bool {
        matches!(*self.state.lock(), TenancyState::Released)
    }
}

/// RAII permit accounting for one concurrent wake in flight against [`Residency`].
pub struct WakePermit {
    in_flight: Arc<AtomicUsize>,
}

impl Drop for WakePermit {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Node Monitor registry `Db -> Arc<Tenancy>` that IS the set of held databases and owns node
/// residency admission limits (Pass C §2, §3.2, T18).
pub struct Residency {
    tenancies: Mutex<BTreeMap<Db, Arc<Tenancy>>>,
    max_held: usize,
    max_wakes_in_flight: usize,
    wakes_in_flight: Arc<AtomicUsize>,
}

impl Residency {
    pub fn new(max_held: usize, max_wakes_in_flight: usize) -> Self {
        Self {
            tenancies: Mutex::new(BTreeMap::new()),
            max_held: max_held.max(1),
            max_wakes_in_flight: max_wakes_in_flight.max(1),
            wakes_in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Returns the existing [`Tenancy`] for `db` or inserts a new `Released` entry.
    pub fn tenancy(&self, db: Db) -> Arc<Tenancy> {
        let mut map = self.tenancies.lock();
        Arc::clone(map.entry(db).or_insert_with(|| Arc::new(Tenancy::new(db, TenancyState::Released))))
    }

    pub fn get(&self, db: Db) -> Option<Arc<Tenancy>> {
        self.tenancies.lock().get(&db).cloned()
    }

    /// Admits a wake against the node's `max_held` and `max_wakes_in_flight` bounds.
    pub fn admit_wake(&self, db: Db) -> Result<WakePermit> {
        let held_count = {
            let map = self.tenancies.lock();
            if map.get(&db).is_some_and(|t| !t.is_released()) {
                0
            } else {
                map.values().filter(|t| !t.is_released()).count()
            }
        };
        if held_count >= self.max_held {
            return Err(ResidencyOverload::AwakeState.into_anomaly());
        }
        let mut current = self.wakes_in_flight.load(Ordering::Acquire);
        loop {
            if current >= self.max_wakes_in_flight {
                return Err(ResidencyOverload::WakesInFlight.into_anomaly());
            }
            match self.wakes_in_flight.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(WakePermit { in_flight: Arc::clone(&self.wakes_in_flight) }),
                Err(actual) => current = actual,
            }
        }
    }

    /// Removes `db` from the registry once its [`Tenancy`] is [`TenancyState::Released`].
    pub fn prune_if_released(&self, db: Db) -> bool {
        let mut map = self.tenancies.lock();
        if map.get(&db).is_some_and(|t| t.is_released()) {
            map.remove(&db);
            return true;
        }
        false
    }

    /// Every database currently held (non-`Released`) on this node.
    pub fn held_databases(&self) -> Vec<Db> {
        self.tenancies
            .lock()
            .iter()
            .filter_map(|(&db, tenancy)| (!tenancy.is_released()).then_some(db))
            .collect()
    }

    pub fn held_count(&self) -> usize {
        self.tenancies.lock().values().filter(|t| !t.is_released()).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[tokio::test]
    async fn residency_swaps_tenancy_state_and_enforces_admission_limits() {
        let residency = Residency::new(2, 1);
        let db1 = Db(Uuid::from_u128(1));
        let db2 = Db(Uuid::from_u128(2));

        let permit = residency.admit_wake(db1).unwrap();
        assert_eq!(
            residency.admit_wake(db2).err().unwrap().code.name,
            "rtdb/overloaded-wakes-in-flight"
        );
        drop(permit);

        let t1 = residency.tenancy(db1);
        let _turn = t1.lock_turn().await;
        t1.swap_state(TenancyState::Waking { expected_version: 1 });
        assert_eq!(residency.held_databases(), vec![db1]);
        assert!(!residency.prune_if_released(db1));

        t1.swap_state(TenancyState::Released);
        assert!(residency.prune_if_released(db1));
        assert!(residency.held_databases().is_empty());
    }
}
