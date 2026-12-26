//! Fixed addresses for the lifetime of a ring. Only the free list changes size.
#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};

use thiserror::Error;

pub const PAGE_SIZE: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BufferId(pub u32);

/// A capability for one checkout. Copying it does not extend its lifetime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BufferLease {
    owner: u64,
    id: BufferId,
    generation: u64,
}

impl BufferLease {
    pub fn id(self) -> BufferId {
        self.id
    }

    pub fn at(self, offset: usize) -> BufferSlice {
        BufferSlice {
            lease: self,
            offset,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BufferSlice {
    pub lease: BufferLease,
    pub offset: usize,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum SlabError {
    #[error("invalid slab dimensions or insufficient address space")]
    Capacity,
    #[error("no free buffers")]
    Exhausted,
    #[error("foreign or expired buffer lease")]
    Stale,
    #[error("the ring still owns this buffer")]
    InFlight,
    #[error("transfer extends beyond the buffer")]
    Bounds,
}

#[derive(Clone, Copy, PartialEq)]
enum State {
    Free,
    Leased,
    InFlight,
}

#[derive(Clone, Copy)]
struct Slot {
    generation: u64,
    state: State,
}

pub struct FixedBufferSlab {
    owner: u64,
    storage: Vec<u8>,
    base: usize,
    stride: usize,
    size: usize,
    slots: Vec<Slot>,
    free: Vec<BufferId>,
}

impl FixedBufferSlab {
    pub fn new(count: u32, buffer_size: usize) -> Result<Self, SlabError> {
        if count == 0 || buffer_size == 0 {
            return Err(SlabError::Capacity);
        }
        let stride = buffer_size
            .checked_next_multiple_of(PAGE_SIZE)
            .ok_or(SlabError::Capacity)?;
        let bytes = stride
            .checked_mul(count as usize)
            .and_then(|n| n.checked_add(PAGE_SIZE - 1))
            .ok_or(SlabError::Capacity)?;
        // Allocate the alignment slack once. Never resize or shrink this Vec.
        let mut storage = Vec::<u8>::new();
        storage
            .try_reserve_exact(bytes)
            .map_err(|_| SlabError::Capacity)?;
        storage.resize(bytes, 0);
        let base = storage.as_ptr().align_offset(PAGE_SIZE);
        if base >= PAGE_SIZE {
            return Err(SlabError::Capacity);
        }

        let mut slots = Vec::new();
        slots
            .try_reserve_exact(count as usize)
            .map_err(|_| SlabError::Capacity)?;
        slots.resize(
            count as usize,
            Slot {
                generation: 0,
                state: State::Free,
            },
        );
        let mut free = Vec::new();
        free.try_reserve_exact(count as usize)
            .map_err(|_| SlabError::Capacity)?;
        free.extend((0..count).rev().map(BufferId));

        // One atomic at construction prevents cross-ring aliasing, including
        // after an allocator reuses the address of a dropped slab.
        static NEXT_OWNER: AtomicU64 = AtomicU64::new(0);
        let owner = NEXT_OWNER
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| SlabError::Capacity)?;
        Ok(Self {
            owner,
            storage,
            base,
            stride,
            size: buffer_size,
            slots,
            free,
        })
    }

    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    pub fn available(&self) -> usize {
        self.free.len()
    }

    pub fn buffer_size(&self) -> usize {
        self.size
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn registration_regions(
        &mut self,
    ) -> Result<impl Iterator<Item = &mut [u8]>, SlabError> {
        if self.available() != self.capacity() {
            return Err(SlabError::InFlight);
        }
        let size = self.size;
        let count = self.slots.len();
        let bytes = self.storage.get_mut(self.base..).ok_or(SlabError::Bounds)?;
        Ok(bytes
            .chunks_exact_mut(self.stride)
            .take(count)
            .filter_map(move |b| b.get_mut(..size)))
    }

    pub fn acquire(&mut self) -> Result<BufferLease, SlabError> {
        let id = self.free.pop().ok_or(SlabError::Exhausted)?;
        let slot = self.slots.get_mut(id.0 as usize).ok_or(SlabError::Stale)?;
        // A slot at u64::MAX retires on return, so generations never wrap.
        slot.generation = slot.generation.checked_add(1).ok_or(SlabError::Capacity)?;
        slot.state = State::Leased;
        Ok(BufferLease {
            owner: self.owner,
            id,
            generation: slot.generation,
        })
    }

    pub fn release(&mut self, lease: BufferLease) -> Result<(), SlabError> {
        let index = self.validate(lease)?;
        let slot = self.slots.get_mut(index).ok_or(SlabError::Stale)?;
        slot.state = State::Free;
        if slot.generation < u64::MAX {
            self.free.push(lease.id);
        }
        Ok(())
    }

    pub fn get(&self, lease: BufferLease) -> Result<&[u8], SlabError> {
        let start = self.base + self.validate(lease)? * self.stride;
        self.storage
            .get(start..start + self.size)
            .ok_or(SlabError::Bounds)
    }

    pub fn get_mut(&mut self, lease: BufferLease) -> Result<&mut [u8], SlabError> {
        let start = self.base + self.validate(lease)? * self.stride;
        self.storage
            .get_mut(start..start + self.size)
            .ok_or(SlabError::Bounds)
    }

    fn validate(&self, lease: BufferLease) -> Result<usize, SlabError> {
        let index = lease.id.0 as usize;
        let slot = self.slots.get(index).ok_or(SlabError::Stale)?;
        if lease.owner != self.owner || slot.generation != lease.generation {
            return Err(SlabError::Stale);
        }
        match slot.state {
            State::Free => Err(SlabError::Stale),
            State::InFlight => Err(SlabError::InFlight),
            State::Leased => Ok(index),
        }
    }

    pub(crate) fn begin(&mut self, buf: BufferSlice, len: usize) -> Result<&mut [u8], SlabError> {
        let index = self.validate(buf.lease)?;
        let end = buf
            .offset
            .checked_add(len)
            .filter(|&n| n <= self.size)
            .ok_or(SlabError::Bounds)?;
        let start = self.base + index * self.stride;
        let bytes = self
            .storage
            .get_mut(start + buf.offset..start + end)
            .ok_or(SlabError::Bounds)?;
        self.slots.get_mut(index).ok_or(SlabError::Stale)?.state = State::InFlight;
        Ok(bytes)
    }

    pub(crate) fn complete(&mut self, lease: BufferLease) {
        if let Some(slot) = self.slots.get_mut(lease.id.0 as usize)
            && lease.owner == self.owner
            && slot.generation == lease.generation
            && slot.state == State::InFlight
        {
            slot.state = State::Leased;
        }
    }

    /// A simulated restart invalidates client leases as well as outstanding I/O.
    pub(crate) fn reset(&mut self) {
        self.free.clear();
        for (index, slot) in self.slots.iter_mut().enumerate().rev() {
            slot.state = State::Free;
            if slot.generation < u64::MAX {
                self.free.push(BufferId(index as u32));
            }
        }
    }
}
