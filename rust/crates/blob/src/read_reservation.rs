use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryReservation;

use rtdb_unit_contract::error::{Error, Result};
use crate::io_region::ReadContext;

#[path = "read_reservation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_reservation_step;
use read_reservation_step as step;

/// The retained and temporary buffers of an object read, excluding provider transport metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectReadAllocation {
    pub retained_bytes: usize,
    pub scratch_bytes: usize,
}

pub fn reserve_read(
    length: usize,
    allocation: ObjectReadAllocation,
    reserve: impl Fn(usize) -> Result<Arc<MemoryReservation>>,
) -> Result<ReadReservation> {
    let retained = reserve(allocation.retained_bytes)?;
    let scratch = step::scratch_request(allocation.scratch_bytes).map(reserve).transpose()?;
    Ok(ReadReservation::funded(length, retained, scratch))
}

/// The memory charge one object read is admitted under; the returned bytes keep it until they drop.
pub struct ReadReservation {
    length: usize,
    retention: Arc<dyn Send + Sync>,
    scratch: Option<Arc<MemoryReservation>>,
}

impl ReadReservation {
    /// `retention` must hold the memory charge for `length` bytes until it is dropped.
    pub fn new<T: Send + Sync + 'static>(length: usize, retention: T) -> Self {
        Self { length, retention: Arc::new(retention), scratch: None }
    }

    /// Holds separate budget reservations for the returned bytes and temporary buffers.
    pub fn funded(
        length: usize,
        retained: Arc<MemoryReservation>,
        scratch: Option<Arc<MemoryReservation>>,
    ) -> Self {
        Self { length, retention: retained, scratch }
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn check_range(&self, range: &Range<u64>) -> Result<()> {
        if !step::range_fits(range.start, range.end, self.length) {
            return Err(Error::Task(
                "reserved read range does not match its allocation reservation".into(),
            ));
        }
        Ok(())
    }

    /// Attaches this reservation's retained and scratch charges to `ctx` so provider tasks
    /// admitted with the returned context keep the allocation alive until drain.
    pub fn read_context(&self, ctx: &ReadContext) -> ReadContext {
        let owner: Arc<dyn Send + Sync> = match &self.scratch {
            Some(scratch) => Arc::new((Arc::clone(&self.retention), Arc::clone(scratch))),
            None => Arc::clone(&self.retention),
        };
        ctx.clone().with_retained_owner(owner)
    }

    /// Transfers the charge to the completed allocation; mismatched byte counts are rejected.
    pub fn finish(self, bytes: Bytes) -> Result<RetainedBytes> {
        let retention = step::passed_on(self.retention, bytes.len(), self.length).ok_or_else(|| Error::Task(
            "reserved read returned a different byte count from its reservation".into(),
        ))?;
        Ok(RetainedBytes { bytes, _retention: retention })
    }
}

/// Read bytes paired with the budget reservation keeping their memory admitted; a clone keeps the charge while
/// either lives.
#[derive(Clone)]
pub struct RetainedBytes {
    bytes: Bytes,
    _retention: Arc<dyn Send + Sync>,
}

impl RetainedBytes {
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Part of the bytes, keeping the charge of all of them.
    pub fn slice(&self, range: Range<usize>) -> Self {
        Self { bytes: self.bytes.slice(range), _retention: Arc::clone(&self._retention) }
    }
}

impl AsRef<[u8]> for RetainedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
