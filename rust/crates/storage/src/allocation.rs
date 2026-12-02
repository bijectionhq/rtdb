use std::sync::atomic::{AtomicU64, Ordering};

use rtdb_format::keys::PhysicalObjectName;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

/// Issues allocation names from a single producer incarnation.
pub struct ObjectAllocator {
    incarnation: Uuid,
    next: AtomicU64,
}

impl ObjectAllocator {
    pub fn fresh() -> Self {
        Self {
            incarnation: Uuid::new_v4(),
            next: AtomicU64::new(0),
        }
    }

    pub fn allocate(&self) -> Result<PhysicalObjectName> {
        let sequence = self
            .next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |sequence| {
                sequence.checked_add(1)
            })
            .map_err(|_| {
                Anomaly::fault(
                    "rtdb.storage/allocation-exhausted",
                    "The object allocator exhausted its sequence numbers",
                )
            })?;
        Ok(PhysicalObjectName {
            incarnation: self.incarnation,
            sequence,
        })
    }

    pub fn incarnation(&self) -> Uuid {
        self.incarnation
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocators_use_distinct_incarnations() {
        let first = ObjectAllocator::fresh();
        let second = ObjectAllocator::fresh();
        let allocated = first.allocate().unwrap();
        assert_ne!(
            allocated.incarnation,
            second.allocate().unwrap().incarnation
        );
        let next = first.allocate().unwrap();
        assert_eq!(allocated.incarnation, next.incarnation);
        assert_eq!(allocated.sequence + 1, next.sequence);
    }

    #[test]
    fn an_exhausted_allocator_never_reuses_a_name() {
        let allocator = ObjectAllocator::fresh();
        allocator.next.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(allocator.allocate().unwrap().sequence, u64::MAX - 1);
        assert!(allocator.allocate().is_err());
        assert!(allocator.allocate().is_err());
    }
}
