#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod allocation_step;

use std::sync::{Arc, Mutex};

use rtdb_value::error::{Anomaly, Result};

use crate::arena::FundedArena;
use crate::credit::{BudgetAlloc, Credit, allocation_size_overflow};
use crate::memory::{MemoryBudget, MemoryReservation};
use allocation_step as step;

/// Call-owned budget scope backed by a chunk-refilled [`Credit`].
/// Keep the scope alive until returned values have been dropped or transferred to another charged owner.
pub struct AllocationScope {
    credit: Credit,
    direct: Mutex<usize>,
}

impl AllocationScope {
    /// Opens a scope backed by a chunk-refilled [`Credit`] over `memory`.
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self::from_credit(Credit::new(memory)))
    }

    /// Opens a scope backed by an existing [`Credit`].
    pub fn from_credit(credit: Credit) -> Self {
        Self { credit, direct: Mutex::new(0) }
    }

    /// Opens a scope with an explicit chunk refill size.
    pub fn with_chunk(memory: &Arc<MemoryBudget>, chunk_bytes: usize) -> Self {
        Self::from_credit(Credit::with_chunk(memory, chunk_bytes))
    }

    /// Borrows the underlying budget for values that acquire and retain their own allocation leases.
    /// This does not transfer the scope's charges; admit owned storage before allocation.
    pub fn memory_budget(&self) -> &Arc<MemoryBudget> {
        self.credit.budget()
    }

    /// Borrows the scope's chunk-refilled [`Credit`].
    pub fn credit(&self) -> &Credit {
        &self.credit
    }

    /// Returns a [`BudgetAlloc`] charging general containers to this scope's [`Credit`].
    pub fn allocator(&self) -> BudgetAlloc {
        self.credit.allocator()
    }

    /// Opens a [`FundedArena`] drawing from this scope's [`Credit`].
    pub fn arena(&self) -> FundedArena {
        FundedArena::new(self.credit.clone())
    }

    /// Transfers the charge for retained allocations to their next owner.
    pub fn into_reservation(self) -> Result<Option<Arc<MemoryReservation>>> {
        let direct = self.take_direct()?;
        let credit = self.credit.clone();
        drop(self);
        Ok(Some(credit.into_or_split_reservation(direct)?))
    }

    /// Opens an empty child scope that charges the same budget and releases its reservations independently.
    pub fn scratch(&self) -> Self {
        Self::from_credit(Credit::with_chunk(self.credit.budget(), self.credit.chunk_bytes()))
    }

    /// Releases every direct charge and unused chunk slack on this scope, leaving live `BudgetAlloc` allocations charged.
    pub fn reset(&self) -> Result<()> {
        let released = self.take_direct()?;
        self.credit.release(released);
        self.credit.flush_unused();
        Ok(())
    }

    /// Takes what the scope owes, which is then nothing. The lock ends here, before the credit takes its own.
    fn take_direct(&self) -> Result<usize> {
        let mut direct = self.direct.lock().map_err(|_| scope_poisoned())?;
        let (taken, left) = step::handed_over(*direct);
        *direct = left;
        Ok(taken)
    }

    /// Charges `bytes` directly to this scope's [`Credit`] before allocation; charges last until `reset` or drop.
    pub fn reserve(&self, bytes: usize) -> Result<()> {
        let mut direct = self.direct.lock().map_err(|_| scope_poisoned())?;
        let next = step::owed_with(*direct, bytes).ok_or_else(allocation_size_overflow)?;
        self.credit.charge(bytes)?;
        *direct = next;
        Ok(())
    }
}

impl Drop for AllocationScope {
    fn drop(&mut self) {
        let direct = *self.direct.get_mut().unwrap_or_else(|poisoned| poisoned.into_inner());
        if step::owes_release(direct) {
            self.credit.release(direct);
        }
    }
}

fn scope_poisoned() -> Anomaly {
    Anomaly::from_code(crate::errors::ALLOCATION_SCOPE, "Expression allocation scope was poisoned")
}

pub fn allocation_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::ALLOCATION_OVERFLOW, "Transaction allocation exceeds address space")
}

pub fn checked_add(left: usize, right: usize) -> Result<usize> {
    rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(allocation_size_overflow)
}

pub fn checked_mul(value: usize, factor: usize) -> Result<usize> {
    rtdb_storage_encoding::byte_sum::ByteSum::of(value).times(factor).bytes_or(allocation_size_overflow)
}
