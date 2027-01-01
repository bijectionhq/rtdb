use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use allocator_api2::alloc::{AllocError, Allocator};
pub use allocator_api2::collections::{TryReserveError, TryReserveErrorKind};

/// A growable vector backed by [`BudgetAlloc`].
pub type FundedVec<T> = allocator_api2::vec::Vec<T, BudgetAlloc>;

use allocator_api2::alloc::Global;
use rtdb_value::error::{Anomaly, Result};

use crate::memory::{MemoryBudget, MemoryReservation};

#[path = "credit_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod credit_step;
use credit_step as step;

/// An immutable buffer whose original allocation has an independent byte reservation.
pub struct FrozenVec<T> {
    values: allocator_api2::vec::Vec<T, Global>,
    reservation: Arc<MemoryReservation>,
}

#[forbid(unsafe_code)]
impl<T> FrozenVec<T> {
    /// Borrows only the initialized elements while the frozen allocation retains its charge.
    pub fn as_slice(&self) -> &[T] {
        self.values.as_slice()
    }

    pub fn reservation(&self) -> &Arc<MemoryReservation> {
        &self.reservation
    }
}

/// Transfers the vector's existing allocation and exact charge to a frozen owner without copying.
pub fn freeze_funded_vec<T>(values: FundedVec<T>) -> FrozenVec<T> {
    #[forbid(unsafe_code)]
    let (reservation, (ptr, len, capacity, allocator)) = {
        let bytes = values.capacity() * std::mem::size_of::<T>();
        #[allow(clippy::expect_used, reason = "The vector holds its allocator's credit, so that credit is shared and has charged these bytes. A frozen vector without its charge would hide memory from the budget.")]
        let reservation = values.allocator().credit().clone().into_or_split_reservation(bytes)
            .expect("A funded vector's allocation is charged to its allocator");
        (reservation, values.into_raw_parts_with_alloc())
    };
    // SAFETY: BudgetAlloc delegates to Global with the same layout. Consuming
    // the vector transfers its pointer, initialized length and capacity together,
    // including the aligned dangling pointer when no allocation was needed.
    #[allow(unsafe_code)]
    let values = unsafe { allocator_api2::vec::Vec::from_raw_parts_in(ptr, len, capacity, Global) };
    #[forbid(unsafe_code)]
    {
        drop(allocator);
        FrozenVec { values, reservation }
    }
}

/// Default chunk refill size for a [`Credit`] slice (64 KiB).
pub const DEFAULT_CREDIT_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct CreditState {
    reservation: MemoryReservation,
    in_use: usize,
    available: usize,
}

#[forbid(unsafe_code)]
impl CreditState {
    /// Keeps `slack` unused bytes and gives the rest of the reservation back.
    fn settle(&mut self, slack: usize) {
        self.available = slack;
        let _ = self.reservation.settle_to(step::together(self.in_use, slack));
    }

    fn flush(&mut self) {
        if step::is_charged(self.available) { self.settle(0); }
    }

    /// Extends the reservation by a chunk, or by `shortfall` alone where the budget has no room for one. The answer is the
    /// slack that is left once the shortfall is used.
    fn refill(&mut self, shortfall: usize, chunk: usize) -> Result<usize> {
        let asked = step::refill_size(shortfall, chunk);
        match self.reservation.extend(asked) {
            Ok(()) => Ok(step::without(asked, shortfall)),
            Err(error) => match step::retry_refill(asked, shortfall) {
                Some(bytes) => self.reservation.extend(bytes).map(|()| 0),
                None => Err(error),
            },
        }
    }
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

#[forbid(unsafe_code)]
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
    #[cfg(test)]
    pub fn in_use_bytes(&self) -> usize { self.state().in_use }

    fn state(&self) -> MutexGuard<'_, CreditState> {
        self.inner.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Total bytes currently held on the backing [`MemoryBudget`] (`in_use + unused chunk slack`).
    pub fn reserved_bytes(&self) -> usize {
        self.state().reservation.bytes()
    }

    /// Charges `bytes` to this credit, refilling from the backing [`MemoryBudget`] in chunks when needed.
    /// Fails before any bytes are allocated when the budget cannot admit `bytes`.
    pub fn charge(&self, bytes: usize) -> Result<()> {
        if !step::is_charged(bytes) {
            return Ok(());
        }
        let mut state = self.inner.state.lock().map_err(|_| credit_poisoned())?;
        let in_use = step::used_with(state.in_use, bytes).ok_or_else(allocation_size_overflow)?;
        let left = match step::from_slack(state.available, bytes) {
            Some(left) => left,
            None => {
                let shortfall = step::without(bytes, state.available);
                state.refill(shortfall, self.inner.chunk_bytes)?
            }
        };
        state.available = left;
        state.in_use = in_use;
        Ok(())
    }

    /// Returns `bytes` to this credit, releasing full chunks back to the [`MemoryBudget`]
    /// so retained slack remains strictly below `chunk_bytes`.
    pub fn release(&self, bytes: usize) {
        if !step::is_charged(bytes) {
            return;
        }
        let mut state = self.state();
        debug_assert!(bytes <= state.in_use, "Credit release of {bytes} bytes exceeds the {} bytes in use", state.in_use);
        let released = step::returned(bytes, state.in_use);
        state.in_use = step::without(state.in_use, released);
        state.available = step::together(state.available, released);
        let chunk = self.inner.chunk_bytes;
        if step::settles(state.available, chunk) {
            let slack = step::kept_slack(state.available, chunk);
            state.settle(slack);
        }
    }

    /// Returns all unused chunk slack to the backing [`MemoryBudget`], keeping only `in_use` charged.
    pub fn flush_unused(&self) { self.state().flush(); }

    /// Transfers this credit's held reservation out when this handle is the sole owner,
    /// or splits off `direct_bytes` when other handles (such as live `BudgetAlloc` allocations) still share the credit.
    pub(crate) fn into_or_split_reservation(self, direct_bytes: usize) -> Result<Arc<MemoryReservation>> {
        match Arc::try_unwrap(self.inner) {
            Ok(inner) => {
                let mut state = inner.state.into_inner().map_err(|_| credit_poisoned())?;
                state.flush();
                Ok(Arc::new(state.reservation))
            }
            Err(shared) => {
                let mut state = shared.state.lock().map_err(|_| credit_poisoned())?;
                let split = state.reservation.split_off(direct_bytes)?;
                state.in_use = step::without(state.in_use, direct_bytes);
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

#[forbid(unsafe_code)]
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

    /// Charge only the additional bytes. A failed growth leaves the original allocation charged.
    fn fund(
        &self,
        additional: usize,
        allocate: impl FnOnce() -> std::result::Result<NonNull<[u8]>, AllocError>,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        self.credit.charge(additional).map_err(|_| AllocError)?;
        let result = allocate();
        if let Some(bytes) = step::allocation_refund(additional, result.is_err()) {
            self.credit.release(bytes);
        }
        result
    }

    fn fund_growth(
        &self,
        old_layout: Layout,
        new_layout: Layout,
        grow: impl FnOnce() -> std::result::Result<NonNull<[u8]>, AllocError>,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() >= old_layout.size());
        self.fund(step::growth_charge(old_layout.size(), new_layout.size()), grow)
    }

    /// Keep the full charge until the allocator has surrendered the old allocation.
    fn shrink_charge(
        &self,
        old_layout: Layout,
        new_layout: Layout,
        shrink: impl FnOnce() -> std::result::Result<NonNull<[u8]>, AllocError>,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        debug_assert!(new_layout.size() <= old_layout.size());
        let allocation = shrink()?;
        self.credit.release(step::released_charge(old_layout.size(), new_layout.size()));
        Ok(allocation)
    }

    fn free(&self, layout: Layout, deallocate: impl FnOnce()) {
        deallocate();
        self.credit.release(step::released_charge(layout.size(), 0));
    }
}

// SAFETY: Every allocation is backed by `Global` and remains valid for any clone of `BudgetAlloc`
// until successfully resized or deallocated by Global. Cloning `BudgetAlloc` clones the shared `Credit`
// handle without moving or invalidating any heap allocation.
#[allow(unsafe_code)]
unsafe impl Allocator for BudgetAlloc {
    #[forbid(unsafe_code)]
    fn allocate(&self, layout: Layout) -> std::result::Result<NonNull<[u8]>, AllocError> {
        self.fund(layout.size(), || Global.allocate(layout))
    }

    #[forbid(unsafe_code)]
    fn allocate_zeroed(&self, layout: Layout) -> std::result::Result<NonNull<[u8]>, AllocError> {
        self.fund(layout.size(), || Global.allocate_zeroed(layout))
    }

    // SAFETY: the caller keeps the contract of `Allocator::deallocate`, and `Global` gets the same pointer and layouts.
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: free invokes this once with the caller's live allocation
        // and matching layout before returning its charge.
        let deallocate = move || unsafe { Global.deallocate(ptr, layout) };
        #[forbid(unsafe_code)]
        self.free(layout, deallocate);
    }

    // SAFETY: the caller keeps the contract of `Allocator::grow`, and `Global` gets the same pointer and layouts.
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        // SAFETY: fund_growth invokes this at most once while the caller's
        // allocation is live, forwarding its pointer and both layouts unchanged.
        let grow = move || unsafe { Global.grow(ptr, old_layout, new_layout) };
        #[forbid(unsafe_code)]
        { self.fund_growth(old_layout, new_layout, grow) }
    }

    // SAFETY: the caller keeps the contract of `Allocator::grow_zeroed`, and `Global` gets the same pointer and layouts.
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        // SAFETY: fund_growth invokes this at most once with the caller's live
        // allocation and unchanged layouts. Global initializes the added bytes.
        let grow = move || unsafe { Global.grow_zeroed(ptr, old_layout, new_layout) };
        #[forbid(unsafe_code)]
        { self.fund_growth(old_layout, new_layout, grow) }
    }

    // SAFETY: the caller keeps the contract of `Allocator::shrink`, and `Global` gets the same pointer and layouts.
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> std::result::Result<NonNull<[u8]>, AllocError> {
        // SAFETY: shrink_charge forwards the caller's live allocation and
        // unchanged layouts once. On failure Global leaves the allocation live.
        let shrink = move || unsafe { Global.shrink(ptr, old_layout, new_layout) };
        #[forbid(unsafe_code)]
        { self.shrink_charge(old_layout, new_layout, shrink) }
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
    if step::lacks_room(vec.len(), vec.capacity(), 1) {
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
    if step::lacks_room(vec.len(), vec.capacity(), slice.len()) {
        try_reserve(vec, slice.len())?;
    }
    vec.extend_from_slice(slice);
    Ok(())
}

/// Resizes `vec` to `new_len` using `value`, charging growth fallibly before allocating.
pub fn try_resize<T: Clone>(vec: &mut FundedVec<T>, new_len: usize, value: T) -> Result<()> {
    if let Some(additional) = step::resize_room(vec.len(), vec.capacity(), new_len) {
        try_reserve(vec, additional)?;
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
    fn refused_growth_never_calls_the_allocator_and_failed_growth_refunds_only_the_delta() {
        let budget = MemoryBudget::new(32);
        let credit = Credit::with_chunk(&budget, 0);
        let alloc = credit.allocator();
        let old = Layout::new::<[u8; 8]>();
        credit.charge(old.size()).unwrap();

        assert!(alloc.fund_growth(old, Layout::new::<[u8; 33]>(), || panic!("over budget")).is_err());
        assert_eq!(credit.in_use_bytes(), 8);
        let mut charged_during_growth = None;
        assert!(alloc.fund_growth(old, Layout::new::<[u8; 32]>(), || {
            charged_during_growth = Some((credit.in_use_bytes(), budget.used_bytes()));
            Err(AllocError)
        }).is_err());
        assert_eq!(charged_during_growth, Some((32, 32)));
        assert_eq!(credit.in_use_bytes(), 8);
        assert_eq!(budget.used_bytes(), 8);
        credit.release(old.size());
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn failed_shrink_keeps_the_full_charge_until_deallocation_returns() {
        let budget = MemoryBudget::new(32);
        let credit = Credit::with_chunk(&budget, 0);
        let alloc = credit.allocator();
        let old = Layout::new::<[u8; 32]>();
        credit.charge(old.size()).unwrap();

        assert!(alloc.shrink_charge(old, Layout::new::<[u8; 8]>(), || {
            assert_eq!(credit.in_use_bytes(), 32);
            Err(AllocError)
        }).is_err());
        assert_eq!(credit.in_use_bytes(), 32);
        assert_eq!(budget.used_bytes(), 32);
        alloc.free(old, || {
            assert_eq!(credit.in_use_bytes(), 32);
            assert_eq!(budget.used_bytes(), 32);
        });
        assert_eq!(credit.in_use_bytes(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn freezing_transfers_spare_capacity_and_only_initialized_owners() {
        let budget = MemoryBudget::new(1024);
        let credit = Credit::with_chunk(&budget, 0);
        let owner = Arc::new(42_u64);
        let mut values = try_funded_vec_with_capacity(8, credit.allocator()).unwrap();
        try_push(&mut values, Arc::clone(&owner)).unwrap();
        let pointer = values.as_ptr();
        let bytes = values.capacity() * std::mem::size_of::<Arc<u64>>();
        let frozen = freeze_funded_vec(values);
        assert_eq!(frozen.as_slice().as_ptr(), pointer);
        assert_eq!(frozen.as_slice().len(), 1);
        assert!(Arc::ptr_eq(&frozen.as_slice()[0], &owner));
        assert_eq!(credit.in_use_bytes(), 0);
        assert_eq!(frozen.reservation().bytes(), bytes);
        assert_eq!(budget.used_bytes(), bytes);
        let reservation = Arc::clone(frozen.reservation());
        drop(frozen);
        assert_eq!(Arc::strong_count(&owner), 1);
        assert_eq!(budget.used_bytes(), bytes);
        drop(reservation);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn freezing_without_an_allocation_preserves_length_and_alignment() {
        #[repr(align(64))]
        struct Aligned;
        let budget = MemoryBudget::new(0);
        let credit = Credit::with_chunk(&budget, 0);
        let empty = freeze_funded_vec(FundedVec::<u64>::new_in(credit.allocator()));
        assert!(empty.as_slice().is_empty());
        assert_eq!(empty.reservation().bytes(), 0);
        let mut values = FundedVec::new_in(credit.allocator());
        try_push(&mut values, Aligned).unwrap();
        let frozen = freeze_funded_vec(values);
        assert_eq!(frozen.as_slice().len(), 1);
        assert!(frozen.as_slice().as_ptr().is_aligned());
        assert_eq!(frozen.reservation().bytes(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn funded_vec_returns_only_the_shrunk_capacity_before_drop() {
        let budget = MemoryBudget::new(256);
        let credit = Credit::with_chunk(&budget, 0);
        let mut values = try_funded_vec_with_capacity::<u64>(32, credit.allocator()).unwrap();
        try_push(&mut values, 42).unwrap();
        assert_eq!(credit.in_use_bytes(), 256);
        values.shrink_to_fit();
        assert_eq!(values.as_slice(), &[42]);
        assert_eq!(credit.in_use_bytes(), 8);
        assert_eq!(budget.used_bytes(), 8);
        drop(values);
        assert_eq!(credit.in_use_bytes(), 0);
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
