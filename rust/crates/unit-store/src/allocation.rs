use std::sync::atomic::{AtomicU64, Ordering};

use rtdb_value::object::PhysicalObjectName;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Issues allocation names from a single producer database id.
pub struct ObjectAllocator {
    database_id: Uuid,
    next: AtomicU64,
}

impl crate::unit_store::UnitStore {
    /// Each producer or retry starts in a fresh namespace on this store's entropy stream.
    pub fn object_allocator(&self) -> Result<ObjectAllocator> {
        ObjectAllocator::fresh(self.keys().entropy().as_ref())
    }
}

impl ObjectAllocator {
    fn fresh(entropy: &dyn logkeeper_contract::effects::Entropy) -> Result<Self> {
        let id = rtdb_effects::entropy::uuid_from(entropy).map_err(rtdb_effects::entropy_failed)?;
        Ok(Self { database_id: Uuid::from_bytes(id), next: AtomicU64::new(0) })
    }

    pub fn allocate(&self) -> Result<PhysicalObjectName> {
        let mut sequence = self.next.load(Ordering::Relaxed);
        loop {
            let next = sequence.checked_add(1).ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::ALLOCATION_EXHAUSTED,
                    "The object allocator exhausted its sequence numbers",
                )
            })?;
            match self.next.compare_exchange_weak(sequence, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(current) => sequence = current,
            }
        }
        Ok(PhysicalObjectName {
            database_id: self.database_id,
            sequence,
        })
    }

    pub fn database_id(&self) -> Uuid {
        self.database_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocators_use_distinct_database_ids() {
        let first = ObjectAllocator::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let second = ObjectAllocator::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let allocated = first.allocate().unwrap();
        assert_ne!(
            allocated.database_id,
            second.allocate().unwrap().database_id
        );
        let next = first.allocate().unwrap();
        assert_eq!(allocated.database_id, next.database_id);
        assert_eq!(allocated.sequence + 1, next.sequence);
    }

    #[test]
    fn an_exhausted_allocator_never_reuses_a_name() {
        let allocator = ObjectAllocator::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        allocator.next.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(allocator.allocate().unwrap().sequence, u64::MAX - 1);
        assert!(allocator.allocate().is_err());
        assert!(allocator.allocate().is_err());
    }
}
