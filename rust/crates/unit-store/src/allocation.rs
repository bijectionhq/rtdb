use std::{fs::File, io::{self, Read}, path::Path, sync::atomic::{AtomicU64, Ordering}};

use bytes::Bytes;
use rtdb_blob::error::Error;

use rtdb_columnar::object_keys::PhysicalObjectName;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Issues allocation names from a single producer database id.
pub struct ObjectAllocator {
    database_id: Uuid,
    next: AtomicU64,
}

impl ObjectAllocator {
    pub fn fresh() -> Self {
        Self {
            database_id: Uuid::new_v4(),
            next: AtomicU64::new(0),
        }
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

pub fn snapshot_file(path: &Path, length: u64) -> Result<Bytes> {
    let mut source = File::open(path).map_err(|error| Error::io(path, error))?;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut snapshot =
        tempfile::tempfile_in(directory).map_err(|error| Error::io(directory, error))?;
    let copied = io::copy(&mut source.by_ref().take(length), &mut snapshot)
        .map_err(|error| Error::io(path, error))?;
    let mut extra = [0];
    if copied != length
        || source
            .read(&mut extra)
            .map_err(|error| Error::io(path, error))?
            != 0
    {
        return Err(Anomaly::from_code(
            crate::errors::ALLOCATION_FILE_LENGTH,
            "The completed file length differs from its recorded length",
        ));
    }
    if length == 0 {
        return Ok(Bytes::new());
    }
    // SAFETY: this anonymous snapshot has no other writer and this handle only maps it before closing.
    let map = unsafe { memmap2::Mmap::map(&snapshot) }.map_err(|error| Error::io(path, error))?;
    Ok(Bytes::from_owner(map))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocators_use_distinct_database_ids() {
        let first = ObjectAllocator::fresh();
        let second = ObjectAllocator::fresh();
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
        let allocator = ObjectAllocator::fresh();
        allocator.next.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(allocator.allocate().unwrap().sequence, u64::MAX - 1);
        assert!(allocator.allocate().is_err());
        assert!(allocator.allocate().is_err());
    }
}
