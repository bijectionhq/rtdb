use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::ObjectKey,
};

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
    let scratch = (allocation.scratch_bytes > 0).then(|| reserve(allocation.scratch_bytes)).transpose()?;
    Ok(ReadReservation::funded(length, retained, scratch))
}

pub struct ReadReservation {
    length: usize,
    retention: Arc<dyn Send + Sync>,
    retained_bytes: usize,
    scratch: Option<(usize, Arc<MemoryReservation>)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadPriority {
    Interactive,
    Scan,
}

pub struct ScanRange {
    pub range: Range<u64>,
    pub reservation: ReadReservation,
    pub digest: Option<[u8; 32]>,
}

pub struct ScanRead {
    pub priority: ReadPriority,
    pub key: ObjectKey,
    pub length: u64,
    pub version: Option<rtdb_value::position::PhysicalObjectVersion>,
    pub ranges: Vec<ScanRange>,
    pub query_memory: Option<Arc<MemoryBudget>>,
}

pub type ScanSink = Box<dyn FnMut(Range<u64>, RetainedBytes) -> Result<()> + Send>;

pub struct ScanFetch {
    pub key: ObjectKey,
    pub length: u64,
    pub version: Option<rtdb_value::position::PhysicalObjectVersion>,
    pub range: Range<u64>,
    pub ends: Vec<u64>,
    pub reservation: ReadReservation,
}

impl ScanFetch {
    pub fn validate(&self) -> Result<()> {
        self.reservation.check_range(&self.range)?;
        if self.range.end > self.length {
            return Err(Error::InvalidRange {
                key: self.key.to_string(),
                start: self.range.start,
                end: self.range.end,
                length: self.length,
            });
        }
        let mut start = self.range.start;
        for end in &self.ends {
            if *end <= start || *end > self.range.end {
                return Err(Error::Task("Scan fetch has an invalid frame boundary".into()));
            }
            start = *end;
        }
        if start != self.range.end {
            return Err(Error::Task("Scan fetch does not cover its range".into()));
        }
        Ok(())
    }
}

impl ReadReservation {
    pub fn new<T: Send + Sync + 'static>(length: usize, retention: T) -> Self {
        Self { length, retention: Arc::new(retention), retained_bytes: 0, scratch: None }
    }

    pub fn funded(
        length: usize,
        retained: Arc<MemoryReservation>,
        scratch: Option<Arc<MemoryReservation>>,
    ) -> Self {
        let retained_bytes = retained.bytes();
        let scratch = scratch.map(|charge| (charge.bytes(), charge));
        Self { length, retention: retained, retained_bytes, scratch }
    }

    pub fn covers(&self, allocation: &ObjectReadAllocation) -> bool {
        self.retained_bytes >= allocation.retained_bytes
            && self.scratch.as_ref().map_or(0, |(bytes, _)| *bytes) >= allocation.scratch_bytes
    }

    pub fn scratch_read(&self, length: usize, allocation: ObjectReadAllocation) -> Result<Self> {
        let required = allocation
            .retained_bytes
            .checked_add(allocation.scratch_bytes)
            .filter(|_| allocation.retained_bytes >= length);
        let (_, charge) = self
            .scratch
            .as_ref()
            .filter(|(bytes, _)| required.is_some_and(|required| required <= *bytes))
            .ok_or_else(|| Error::Closed("Nested read exceeds its scratch reservation".into()))?;
        let scratch =
            (allocation.scratch_bytes > 0).then(|| (allocation.scratch_bytes, Arc::clone(charge)));
        Ok(Self {
            length,
            retention: Arc::clone(charge) as Arc<dyn Send + Sync>,
            retained_bytes: allocation.retained_bytes,
            scratch,
        })
    }

    pub fn try_fund_additional_read(
        &self,
        length: usize,
        allocation: ObjectReadAllocation,
    ) -> Option<Self> {
        if allocation.retained_bytes < length {
            return None;
        }
        let (_, prior) = self.scratch.as_ref()?;
        let budget = prior.budget();
        let retained = budget.try_reserve(allocation.retained_bytes)?;
        let scratch = budget.try_reserve(allocation.scratch_bytes)?;
        Some(Self::funded(length, retained, Some(scratch)))
    }

    pub fn take_scratch_read(
        &mut self,
        length: usize,
        allocation: ObjectReadAllocation,
    ) -> Result<Self> {
        let read = self.scratch_read(length, allocation)?;
        self.scratch.take();
        Ok(read)
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn check_range(&self, range: &Range<u64>) -> Result<()> {
        if range.end.checked_sub(range.start) != Some(self.length as u64) {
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
            Some((_, scratch)) => Arc::new((Arc::clone(&self.retention), Arc::clone(scratch))),
            None => Arc::clone(&self.retention),
        };
        ctx.clone().with_retained_owner(owner)
    }

    pub fn retain_part(&self, bytes: Bytes) -> Result<RetainedBytes> {
        if bytes.len() > self.length {
            return Err(Error::Task("reserved read returned more bytes than admitted".into()));
        }
        Ok(RetainedBytes { bytes, _retention: Arc::clone(&self.retention) })
    }

    pub fn finish(self, bytes: Bytes) -> Result<RetainedBytes> {
        if bytes.len() != self.length {
            return Err(Error::Task(
                "reserved read returned a different byte count from its reservation".into(),
            ));
        }
        Ok(RetainedBytes { bytes, _retention: self.retention })
    }
}

/// Read bytes paired with the budget reservation keeping their memory admitted.
#[derive(Clone)]
pub struct RetainedBytes {
    bytes: Bytes,
    _retention: Arc<dyn Send + Sync>,
}

impl RetainedBytes {
    pub fn from_reserved(bytes: Bytes, retention: Arc<dyn Send + Sync>) -> Self {
        Self { bytes, _retention: retention }
    }

    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn slice(&self, range: Range<usize>) -> Self {
        Self { bytes: self.bytes.slice(range), _retention: Arc::clone(&self._retention) }
    }

    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }
}

impl std::ops::Deref for RetainedBytes {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}
