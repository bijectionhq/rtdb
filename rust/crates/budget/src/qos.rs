//! The request slots of a node, shared fairly by the databases that it serves.
//!
//! [`SharedQosGovernor`] keeps the slots behind a lock and [`slots`] decides who gets the next one. A [`QosLease`] is one slot,
//! and gives it back when it drops.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slots;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Overload, Result};

use slots::{Refused, RequestSlots};

/// The request slots of one node.
#[derive(Debug)]
pub struct SharedQosGovernor {
    slots: Mutex<RequestSlots>,
}

/// One request slot of a database. Dropping it gives the slot back.
#[derive(Debug)]
pub struct QosLease {
    governor: Arc<SharedQosGovernor>,
    database: DatabaseId,
}

impl Drop for QosLease {
    fn drop(&mut self) { self.governor.slots().give_back(self.database); }
}

impl SharedQosGovernor {
    /// The governor of a node that serves `slots` requests at once.
    pub fn new(slots: u64) -> Arc<Self> { Arc::new(Self { slots: Mutex::new(RequestSlots::new(slots)) }) }

    /// The governor of a node with this much execution memory: 128 slots for each 64 MiB.
    pub fn for_memory(memory_bytes: u64) -> Arc<Self> { Self::new(slots::slots_for(memory_bytes)) }

    fn slots(&self) -> MutexGuard<'_, RequestSlots> { self.slots.lock().unwrap_or_else(PoisonError::into_inner) }

    /// One slot for a request of `database`, or a typed overload.
    pub fn admit_request(self: &Arc<Self>, database: DatabaseId) -> Result<QosLease> {
        match self.slots().take(database) {
            Ok(()) => Ok(QosLease { governor: Arc::clone(self), database }),
            Err(refused) => Err(refusal(refused, database)),
        }
    }

    /// How many slots `database` holds.
    pub fn held(&self, database: DatabaseId) -> u64 { self.slots().held(database) }

    /// How many databases hold a slot.
    pub fn databases(&self) -> usize { self.slots().databases() }
}

fn refusal(refused: Refused, database: DatabaseId) -> Anomaly {
    Anomaly::overloaded(Overload::Connections, match refused {
        Refused::Full => format!("Every request slot of the node is in use, so database {database} gets none"),
        Refused::OverShare => format!("Database {database} has its fair share of the request slots, and the free ones are for others"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{BusyKind, Kind};

    fn db(n: u64) -> DatabaseId { DatabaseId::from_log_number(u128::from(n)) }

    fn all(governor: &Arc<SharedQosGovernor>, database: DatabaseId) -> Vec<QosLease> {
        std::iter::from_fn(|| governor.admit_request(database).ok()).collect()
    }

    #[test]
    fn a_database_that_is_alone_leaves_one_slot_for_a_newcomer() {
        for slots in 2..=64 {
            let governor = SharedQosGovernor::new(slots);
            let held = all(&governor, db(1));
            assert_eq!(held.len() as u64, slots - 1);
            assert!(matches!(governor.admit_request(db(1)).unwrap_err().code.kind, Kind::Busy(BusyKind::Overloaded(_))));
            assert!(governor.admit_request(db(2)).is_ok());
        }
        let one = SharedQosGovernor::new(1);
        assert_eq!(all(&one, db(1)).len(), 1, "a node with one slot reserves none");
        assert!(SharedQosGovernor::new(0).admit_request(db(1)).is_err());
    }

    #[test]
    fn a_freed_slot_goes_to_the_newcomer_and_not_to_who_has_their_share() {
        let governor = SharedQosGovernor::new(8);
        let mut first = all(&governor, db(1));
        let second = governor.admit_request(db(2)).unwrap();
        assert!(governor.admit_request(db(3)).is_err(), "the node is full");
        first.pop();
        assert!(governor.admit_request(db(1)).is_err(), "it has more than its share, and one slot is left");
        let third = governor.admit_request(db(3)).unwrap();
        assert_eq!([1, 2, 3].map(|n| governor.held(db(n))), [6, 1, 1]);
        drop((first, second, third));
    }

    #[test]
    fn a_busy_database_does_not_take_what_another_lacks_of_its_share() {
        let governor = SharedQosGovernor::new(21);
        let _base = governor.admit_request(db(2)).unwrap();
        let busy = all(&governor, db(1));
        assert_eq!(busy.len(), 10, "half of the slots that are not reserved");
        let rest = all(&governor, db(2));
        assert_eq!(rest.len(), 9, "the rest of its share");
    }

    #[test]
    fn a_database_without_a_slot_is_not_counted() {
        let governor = SharedQosGovernor::new(4);
        for n in 10..1_000 { drop(governor.admit_request(db(n)).unwrap()); }
        assert_eq!(governor.databases(), 0, "it leaves with its last slot");
        let held = all(&governor, db(1));
        let other = governor.admit_request(db(2)).unwrap();
        for n in 10..1_000 { assert!(governor.admit_request(db(n)).is_err()); }
        assert_eq!(governor.databases(), 2, "a refusal lists nobody");
        drop((held, other));
        assert_eq!((governor.databases(), governor.held(db(1))), (0, 0));
        assert_eq!(all(&governor, db(3)).len(), 3);
    }

    #[test]
    fn the_slots_follow_the_memory_of_the_node() {
        let slots = |memory_bytes| all(&SharedQosGovernor::for_memory(memory_bytes), db(1)).len() + 1;
        assert_eq!([0, 1, 64 << 20, 512 << 20].map(slots), [128, 128, 128, 1_024]);
    }
}
