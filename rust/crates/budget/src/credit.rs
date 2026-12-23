use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};

pub use allocator_api2::alloc::{AllocError, Allocator};
pub use allocator_api2::collections::{TryReserveError, TryReserveErrorKind};

/// A growable vector backed by [`BudgetAlloc`].
pub type FundedVec<T> = allocator_api2::vec::Vec<T, BudgetAlloc>;

use allocator_api2::alloc::Global;
use rtdb_value::error::{Anomaly, Result};

use crate::memory::{MemoryBudget, MemoryReservation};

/// An immutable buffer whose original allocation has an independent byte reservation.
pub struct FrozenVec<T> {
    _values: allocator_api2::vec::Vec<T, Global>,
    reservation: Arc<MemoryReservation>,
}

impl<T> FrozenVec<T> {
    pub fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }
}

/// Transfers the vector's existing allocation and exact charge to a frozen owner without copying.
#[allow(unsafe_code)]
pub fn freeze_funded_vec<T>(values: FundedVec<T>) -> FrozenVec<T> {
    let bytes = values.capacity() * std::mem::size_of::<T>();
    #[allow(clippy::expect_used, reason = "The vector holds its allocator's credit, so that credit is shared and has charged these bytes. A frozen vector without its charge would hide memory from the budget.")]
    let reservation = values.allocator().credit().clone().into_or_split_reservation(bytes)
        .expect("A funded vector's allocation is charged to its allocator");
    let (ptr, len, capacity, allocator) = values.into_raw_parts_with_alloc();
    // SAFETY: BudgetAlloc delegates to Global with the same layout. The vector
    // transfers its allocation and initialized elements, and the reservation now owns its charge.
    let values = unsafe { allocator_api2::vec::Vec::from_raw_parts_in(ptr, len, capacity, Global) };
    drop(allocator);
    FrozenVec { _values: values, reservation }
}

/// Default chunk refill size for a [`Credit`] slice (64 KiB).
pub const DEFAULT_CREDIT_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct CreditState {
    reservation: MemoryReservation,
    in_use: usize,
    available: usize,
}

#[derive(Debug)]
struct CreditInner {
    budget: Arc<MemoryBudget>,
    chunk_bytes: usize,
    state: Mutex<CreditState>,
}

/// Chunk-refilled budget slice shared by containers and arenas within one scope.
/// Never under-charges its `MemoryBudget`; over-charges by strictly less than one chunk
/// (`chunk_bytes`, default 64 KiB) per live scope.
#[derive(Clone, Debug)]
pub struct Credit {
    inner: Arc<CreditInner>,
}

impl Credit {
    /// Opens a credit slice over `budget` with [`DEFAULT_CREDIT_CHUNK_BYTES`] refill granularity.
    pub fn new(budget: &Arc<MemoryBudget>) -> Self {
        Self::with_chunk(budget, DEFAULT_CREDIT_CHUNK_BYTES)
    }

    /// Opens a credit slice over `budget` with an explicit chunk size.
    /// A chunk size of zero charges and releases exact byte counts with no chunk over-charge.
    pub fn with_chunk(budget: &Arc<MemoryBudget>, chunk_bytes: usize) -> Self {
        Self {
            inner: Arc::new(CreditInner {
                budget: Arc::clone(budget),
                chunk_bytes,
                state: Mutex::new(CreditState {
                    reservation: budget.empty_reservation(),
                    in_use: 0,
                    available: 0,
                }),
            }),
        }
    }

    pub fn budget(&self) -> &Arc<MemoryBudget> {
        &self.inner.budget
    }

    pub fn chunk_bytes(&self) -> usize {
        self.inner.chunk_bytes
    }

    /// Returns a [`BudgetAlloc`] charging allocations to this credit.
    pub fn allocator(&self) -> BudgetAlloc {
        BudgetAlloc { credit: self.clone() }
    }

    /// Exact bytes currently allocated or directly reserved from this credit.
    pub fn in_use_bytes(&self) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.in_use
    }

    /// Total bytes currently held on the backing [`MemoryBudget`] (`in_use + unused chunk slack`).
    pub fn reserved_bytes(&self) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.reservation.bytes()
    }

    /// Unused pre-fetched chunk slack currently held (`< chunk_bytes` whenever `chunk_bytes > 0`).
    pub fn unused_bytes(&self) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.available
    }

    /// Charges `bytes` to this credit, refilling from the backing [`MemoryBudget`] in chunks when needed.
    /// Fails before any bytes are allocated when the budget cannot admit `bytes`.
    pub fn charge(&self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let mut state = self.inner.state.lock().map_err(|_| credit_poisoned())?;
        let new_in_use = state.in_use.checked_add(bytes).ok_or_else(allocation_size_overflow)?;
        if state.available >= bytes {
            state.available -= bytes;
            state.in_use = new_in_use;
            return Ok(());
        }
        let shortfall = bytes - state.available;
        let chunk = self.inner.chunk_bytes;
        let desired_add = if chunk == 0 { shortfall } else { shortfall.max(chunk) };
        let current_reserved = state.reservation.bytes();
        if let Some(desired_total) = current_reserved.checked_add(desired_add) {
            match state.reservation.grow_to(desired_total) {
                Ok(()) => {
                    state.available = desired_add - shortfall;
                    state.in_use = new_in_use;
                    return Ok(());
                }
                Err(error) if desired_add == shortfall => return Err(error),
                Err(_) => {}
            }
        } else if desired_add == shortfall {
            return Err(allocation_size_overflow());
        }
        let exact_total = current_reserved.checked_add(shortfall).ok_or_else(allocation_size_overflow)?;
        state.reservation.grow_to(exact_total)?;
        state.available = 0;
        state.in_use = new_in_use;
        Ok(())
    }

    /// Returns `bytes` to this credit, releasing full chunks back to the [`MemoryBudget`]
    /// so retained slack remains strictly below `chunk_bytes`.
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        debug_assert!(bytes <= state.in_use, "Credit release of {bytes} bytes exceeds the {} bytes in use", state.in_use);
        let released = bytes.min(state.in_use);
        state.in_use -= released;
        state.available += released;
        let chunk = self.inner.chunk_bytes;
        if chunk == 0 {
            state.available = 0;
            let target = state.in_use;
            let _ = state.reservation.shrink_to(target);
        } else if state.available >= chunk {
            let keep = state.available % chunk;
            state.available = keep;
            let target = state.in_use + keep;
            let _ = state.reservation.shrink_to(target);
        }
    }

    /// Returns all unused chunk slack to the backing [`MemoryBudget`], keeping only `in_use` charged.
    pub fn flush_unused(&self) {
        let mut state = self.inner.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.available != 0 {
            state.available = 0;
            let target = state.in_use;
            let _ = state.reservation.shrink_to(target);
        }
    }

    /// Transfers this credit's held reservation out when this handle is the sole owner,
    /// or splits off `direct_bytes` when other handles (such as live `BudgetAlloc` allocations) still share the credit.
    pub(crate) fn into_or_split_reservation(self, direct_bytes: usize) -> Result<Arc<MemoryReservation>> {
        match Arc::try_unwrap(self.inner) {
            Ok(inner) => {
                let mut state = inner.state.into_inner().map_err(|_| credit_poisoned())?;
                if state.available != 0 {
                    state.available = 0;
                    let target = state.in_use;
                    let _ = state.reservation.shrink_to(target);
                }
                Ok(Arc::new(state.reservation))
            }
            Err(shared) => {
                let mut state = shared.state.lock().map_err(|_| credit_poisoned())?;
                let split = state.reservation.split_off(direct_bytes)?;
                state.in_use = state.in_use.saturating_sub(direct_bytes);
                Ok(split)
            }
        }
    }
}

/// `allocator_api2::Allocator` charging every allocation, growth, shrink and deallocation
/// to a [`Credit`]. Satisfies `Send + Sync + RefUnwindSafe`.
#[derive(Clone, Debug)]
pub struct BudgetAlloc {
    credit: Credit,
}

impl BudgetAlloc {
    pub fn new(credit: Credit) -> Self {
        Self { credit }
    }

    pub fn credit(&self) -> &Credit {
        &self.credit
    }

    pub fn budget(&self) -> &Arc<MemoryBudget> {
        self.credit.budget()
    }
}

// SAFETY: Every allocation is backed by `Global` and remains valid for any clone of `BudgetAlloc`
// until deallocated through `Global::deallocate`. Cloning `BudgetAlloc` clones the shared `Credit`
// handle without moving or invalidating any heap allocation.
#[allow(unsafe_code)]
unsafe impl Allocator for BudgetAlloc {
    fn allocate(&self, layout: Layout) -> std::result::Result<NonNull<[u8]>, AllocError> {
        let size = layout.size();
        if size == 0 {
            return Global.allocate(layout);
        }
        self.credit.charge(size).map_err(|_| AllocError)?;
        match Global.allocate(layout) {
            Ok(ptr) => Ok(ptr),
            Err(err) => {
                self.credit.release(size);
                Err(err)
            }
        }
    }

    fn allocate_zeroed(&self, layout: Layout) -> std::result::Result<NonNull<[u8]>, AllocError> {
        let size = layout.size();
        if size == 0 {
            return Global.allocate_zeroed(layout);
        }
        self.credit.charge(size).map_err(|_| AllocError)?;
        match Global.allocate_zeroed(layout) {
            Ok(ptr) => Ok(ptr),
            Err(err) => {
                self.credit.release(size);
                Err(err)
            }
        }
    }

    // SAFETY: the caller keeps the contract of `Allocator::deallocate`, and `Global` gets the same pointer and layouts.
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let size = layout.size();
        // SAFETY: forwarded from caller's `Allocator::deallocate` contract.
        unsafe { Global.deallocate(ptr, layout) };
        if size != 0 {
            self.credit.release(size);
        }
    }

    // SAFETY: the caller keeps the contract of `Allocator::grow`, and `Global` gets the same pointer and layouts.
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() >= old_layout.size());
        let delta = new_layout.size() - old_layout.size();
        if delta != 0 {
            self.credit.charge(delta).map_err(|_| AllocError)?;
        }
        // SAFETY: forwarded from caller's `Allocator::grow` contract.
        match unsafe { Global.grow(ptr, old_layout, new_layout) } {
            Ok(new_ptr) => Ok(new_ptr),
            Err(err) => {
                if delta != 0 {
                    self.credit.release(delta);
                }
                Err(err)
            }
        }
    }

    // SAFETY: the caller keeps the contract of `Allocator::grow_zeroed`, and `Global` gets the same pointer and layouts.
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() >= old_layout.size());
        let delta = new_layout.size() - old_layout.size();
        if delta != 0 {
            self.credit.charge(delta).map_err(|_| AllocError)?;
        }
        // SAFETY: forwarded from caller's `Allocator::grow_zeroed` contract.
        match unsafe { Global.grow_zeroed(ptr, old_layout, new_layout) } {
            Ok(new_ptr) => Ok(new_ptr),
            Err(err) => {
                if delta != 0 {
                    self.credit.release(delta);
                }
                Err(err)
            }
        }
    }

    // SAFETY: the caller keeps the contract of `Allocator::shrink`, and `Global` gets the same pointer and layouts.
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() <= old_layout.size());
        // SAFETY: forwarded from caller's `Allocator::shrink` contract.
        let new_ptr = unsafe { Global.shrink(ptr, old_layout, new_layout)? };
        let delta = old_layout.size() - new_layout.size();
        if delta != 0 {
            self.credit.release(delta);
        }
        Ok(new_ptr)
    }
}

/// Converts a fallible reservation failure from a [`BudgetAlloc`]-backed container into an RTDB [`Anomaly`].
pub fn map_reserve_error(error: TryReserveError, budget: &MemoryBudget) -> Anomaly {
    match error.kind() {
        TryReserveErrorKind::CapacityOverflow => allocation_size_overflow(),
        TryReserveErrorKind::AllocError { layout, .. } => Anomaly::from_code(crate::errors::MEMORY_BUDGET_EXCEEDED, format!(
                "Cannot allocate {} bytes from budget {} with {} retained",
                layout.size(),
                budget.limit_bytes(),
                budget.used_bytes()
            )),
    }
}

/// Creates a new [`FundedVec`] with at least `capacity` elements, refusing fallibly before allocation.
pub fn try_funded_vec_with_capacity<T>(capacity: usize, alloc: BudgetAlloc) -> Result<FundedVec<T>> {
    let mut vec = FundedVec::new_in(alloc);
    if capacity != 0 {
        try_reserve_exact(&mut vec, capacity)?;
    }
    Ok(vec)
}

/// Reserves capacity for at least `additional` more elements in `vec`, refusing fallibly on budget exhaustion.
pub fn try_reserve<T>(vec: &mut FundedVec<T>, additional: usize) -> Result<()> {
    let budget = vec.allocator().budget().clone();
    vec.try_reserve(additional).map_err(|error| map_reserve_error(error, &budget))
}

/// Reserves exact capacity for `additional` more elements in `vec`, refusing fallibly on budget exhaustion.
pub fn try_reserve_exact<T>(vec: &mut FundedVec<T>, additional: usize) -> Result<()> {
    let budget = vec.allocator().budget().clone();
    vec.try_reserve_exact(additional).map_err(|error| map_reserve_error(error, &budget))
}

/// Pushes `value` onto `vec`, charging growth fallibly before any allocation occurs.
pub fn try_push<T>(vec: &mut FundedVec<T>, value: T) -> Result<()> {
    if vec.len() == vec.capacity() {
        try_reserve(vec, 1)?;
    }
    vec.push(value);
    Ok(())
}

/// Appends a slice onto `vec`, charging growth fallibly before copying.
pub fn try_extend_from_slice<T: Copy>(vec: &mut FundedVec<T>, slice: &[T]) -> Result<()> {
    if slice.is_empty() {
        return Ok(());
    }
    if vec.capacity() - vec.len() < slice.len() {
        try_reserve(vec, slice.len())?;
    }
    vec.extend_from_slice(slice);
    Ok(())
}

/// Resizes `vec` to `new_len` using `value`, charging growth fallibly before allocating.
pub fn try_resize<T: Clone>(vec: &mut FundedVec<T>, new_len: usize, value: T) -> Result<()> {
    if let Some(additional) = new_len.checked_sub(vec.len()) {
        if additional != 0 && vec.capacity() - vec.len() < additional {
            try_reserve(vec, additional)?;
        }
    }
    vec.resize(new_len, value);
    Ok(())
}

fn credit_poisoned() -> Anomaly {
    Anomaly::from_code(crate::errors::ALLOCATION_SCOPE, "Budget credit state was poisoned")
}

pub(crate) fn allocation_size_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::ALLOCATION_SIZE, "Expression allocation exceeds addressable memory")
}

#[cfg(test)]
mod tests {
    use std::panic::RefUnwindSafe;

    use super::*;

    fn assert_allocation_traits<T: Send + Sync + RefUnwindSafe>() {}

    #[test]
    fn credit_and_budget_alloc_satisfy_arrow_allocation_auto_traits() {
        assert_allocation_traits::<Credit>();
        assert_allocation_traits::<BudgetAlloc>();
        assert_allocation_traits::<FundedVec<u8>>();
        assert_allocation_traits::<FundedVec<i64>>();
        assert_allocation_traits::<FundedVec<i128>>();
    }

    #[test]
    fn credit_never_under_charges_and_bounds_overcharge_below_one_chunk() {
        let budget = MemoryBudget::new(1024 * 1024);
        let credit = Credit::with_chunk(&budget, 4096);
        assert_eq!(budget.used_bytes(), 0);

        credit.charge(100).unwrap();
        assert_eq!(credit.in_use_bytes(), 100);
        assert_eq!(budget.used_bytes(), 4096);
        assert!(budget.used_bytes() - credit.in_use_bytes() < 4096);

        credit.charge(4000).unwrap();
        assert_eq!(credit.in_use_bytes(), 4100);
        assert_eq!(budget.used_bytes(), 8192);
        assert!(budget.used_bytes() - credit.in_use_bytes() < 4096);

        credit.release(4050);
        assert_eq!(credit.in_use_bytes(), 50);
        assert_eq!(budget.used_bytes(), 4096);
        assert!(budget.used_bytes() - credit.in_use_bytes() < 4096);

        credit.release(50);
        assert_eq!(credit.in_use_bytes(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn credit_falls_back_to_exact_shortfall_under_tight_budget() {
        let budget = MemoryBudget::new(512);
        let credit = Credit::new(&budget);
        credit.charge(256).unwrap();
        assert_eq!(budget.used_bytes(), 256);
        credit.charge(256).unwrap();
        assert_eq!(budget.used_bytes(), 512);
        assert_eq!(credit.charge(1).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(budget.used_bytes(), 512);
        drop(credit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn funded_vec_charges_on_growth_and_releases_on_drop() {
        let budget = MemoryBudget::new(256);
        let credit = Credit::with_chunk(&budget, 0);
        {
            let mut vec: FundedVec<u64> = FundedVec::new_in(credit.allocator());
            for i in 0..32u64 {
                try_push(&mut vec, i).unwrap();
            }
            assert_eq!(credit.in_use_bytes(), vec.capacity() * std::mem::size_of::<u64>());
            assert_eq!(budget.used_bytes(), 256);
            assert_eq!(try_push(&mut vec, 32).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(vec.len(), 32);
        }
        assert_eq!(credit.in_use_bytes(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }
}
