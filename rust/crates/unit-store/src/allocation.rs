use std::sync::atomic::{AtomicU64, Ordering};

use rtdb_storage_encoding::object::PhysicalObjectName;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[path = "allocation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod allocation_step;

/// Issues allocation names from a single producer database id.
pub struct ObjectAllocator {
    database_id: Uuid,
    next: AtomicU64,
}

/// The three positions consumed by one file, including the optional unit set.
/// An unused position stays spent even when the upload is abandoned.
#[non_exhaustive]
pub struct FileNames {
    pub data: PhysicalObjectName,
    pub metadata: PhysicalObjectName,
    pub unit_set: PhysicalObjectName,
}

impl crate::unit_store::UnitStore {
    /// Each producer or retry starts in a fresh namespace on this store's entropy stream.
    pub fn object_allocator(&self) -> Result<ObjectAllocator> {
        ObjectAllocator::fresh(self.keys().entropy().as_ref())
    }
}

impl ObjectAllocator {
    fn fresh(entropy: &dyn bijection_effects::Entropy) -> Result<Self> {
        let id = rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Self { database_id: Uuid::from_bytes(id), next: AtomicU64::new(0) })
    }

    fn reserve(&self, count: u64) -> Result<u64> {
        self.next.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| allocation_step::advanced(next, count))
            .map_err(|_| Anomaly::from_code(
                rtdb_unit_contract::errors::ALLOCATION_EXHAUSTED,
                "The object allocator exhausted its sequence numbers",
            ))
    }

    fn name(&self, sequence: u64) -> PhysicalObjectName {
        PhysicalObjectName { database_id: self.database_id, sequence }
    }

    pub fn allocate(&self) -> Result<PhysicalObjectName> {
        Ok(self.name(self.reserve(allocation_step::object_span())?))
    }

    pub fn reserve_file(&self) -> Result<FileNames> {
        let start = self.reserve(allocation_step::file_span())?;
        Ok(FileNames {
            data: self.name(allocation_step::data_at(start)),
            metadata: self.name(allocation_step::metadata_at(start)),
            unit_set: self.name(allocation_step::unit_set_at(start)),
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
    fn file_reservation_is_all_or_nothing_and_abandonment_spends_the_range() {
        let allocator = ObjectAllocator::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        allocator.next.store(u64::MAX - 5, Ordering::Relaxed);
        let file = allocator.reserve_file().unwrap();
        assert_eq!(file.data.sequence, u64::MAX - 5);
        assert_eq!(file.metadata.sequence, u64::MAX - 4);
        assert_eq!(file.unit_set.sequence, u64::MAX - 3);
        assert!(allocator.reserve_file().is_err());
        assert_eq!(allocator.allocate().unwrap().sequence, u64::MAX - 2);
        assert_eq!(allocator.allocate().unwrap().sequence, u64::MAX - 1);
        assert!(allocator.allocate().is_err());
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
