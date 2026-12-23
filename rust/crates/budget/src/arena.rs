#![allow(unsafe_code)]

use std::alloc::Layout;
use std::cell::RefCell;
use std::mem::needs_drop;
use std::ptr::NonNull;
use std::sync::Arc;

use allocator_api2::alloc::Allocator;
use rtdb_value::error::{Anomaly, Result};

use crate::allocation::AllocationScope;
use crate::credit::{BudgetAlloc, Credit, FundedVec, try_push};
use crate::memory::MemoryBudget;

/// Minimum chunk size allocated by [`FundedArena`] when no larger allocation is requested.
pub const DEFAULT_ARENA_CHUNK_BYTES: usize = 4096;

const MIN_CHUNK_ALIGN: usize = 16;

struct Chunk {
    ptr: NonNull<u8>,
    layout: Layout,
    used: usize,
    alloc: BudgetAlloc,
}

impl Chunk {
    fn new(size: usize, align: usize, alloc: BudgetAlloc) -> Result<Self> {
        let align = align.max(MIN_CHUNK_ALIGN);
        let size = size.max(1);
        let layout = Layout::from_size_align(size, align).map_err(|_| arena_overflow())?;
        let ptr = alloc.allocate(layout).map_err(|_| arena_budget_exceeded(size, alloc.budget()))?;
        Ok(Self {
            ptr: ptr.cast::<u8>(),
            layout,
            used: 0,
            alloc,
        })
    }

    fn try_alloc(&mut self, layout: Layout) -> Option<NonNull<u8>> {
        let base = self.ptr.as_ptr() as usize;
        let current = base.checked_add(self.used)?;
        let align_mask = layout.align() - 1;
        let aligned = current.checked_add(align_mask)? & !align_mask;
        let offset = aligned - base;
        let end = offset.checked_add(layout.size())?;
        if end > self.layout.size() {
            return None;
        }
        self.used = end;
        // SAFETY: `offset < self.layout.size()` (or `==` for zero-sized layout) within the live chunk allocation.
        let ptr = unsafe { self.ptr.as_ptr().add(offset) };
        NonNull::new(ptr)
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` was allocated with `self.layout` from `self.alloc` and is deallocated once here.
        unsafe { self.alloc.deallocate(self.ptr, self.layout) };
    }
}

struct DropEntry {
    ptr: *mut u8,
    drop_fn: unsafe fn(*mut u8),
}

struct ArenaState {
    chunks: FundedVec<Chunk>,
    drops: FundedVec<DropEntry>,
    allocated_bytes: usize,
    chunk_bytes: usize,
    next_chunk_bytes: usize,
}

/// Credit-backed bump arena for parsers, binders and AST construction.
/// Every chunk is allocated through [`BudgetAlloc`] on the arena's [`Credit`],
/// so memory is refused before it is allocated and released on drop or reset.
pub struct FundedArena {
    credit: Credit,
    alloc: BudgetAlloc,
    state: RefCell<ArenaState>,
}

impl FundedArena {
    /// Creates an empty arena backed by `credit`.
    pub fn new(credit: Credit) -> Self {
        Self::with_chunk_size(credit, DEFAULT_ARENA_CHUNK_BYTES)
    }

    /// Creates an empty arena backed by `credit` with a custom initial chunk size.
    pub fn with_chunk_size(credit: Credit, initial_chunk_bytes: usize) -> Self {
        let alloc = credit.allocator();
        let initial_chunk_bytes = initial_chunk_bytes.max(64);
        Self {
            credit,
            alloc: alloc.clone(),
            state: RefCell::new(ArenaState {
                chunks: FundedVec::new_in(alloc.clone()),
                drops: FundedVec::new_in(alloc),
                allocated_bytes: 0,
                chunk_bytes: 0,
                next_chunk_bytes: initial_chunk_bytes,
            }),
        }
    }

    /// Creates an arena drawing on `scope`'s [`Credit`].
    pub fn from_scope(scope: &AllocationScope) -> Self {
        Self::new(scope.credit().clone())
    }

    /// Creates an arena with a fresh [`Credit`] over `budget`.
    pub fn from_budget(budget: &Arc<MemoryBudget>) -> Self {
        Self::new(Credit::new(budget))
    }

    pub fn credit(&self) -> &Credit {
        &self.credit
    }

    pub fn allocator(&self) -> BudgetAlloc {
        self.alloc.clone()
    }

    /// Bytes bumped inside arena chunks so far.
    pub fn allocated_bytes(&self) -> usize {
        self.state.borrow().allocated_bytes
    }

    /// Total chunk capacity currently allocated from the backing [`Credit`].
    pub fn chunk_bytes(&self) -> usize {
        self.state.borrow().chunk_bytes
    }

    /// Allocates uninitialized space matching `layout` from the arena.
    pub fn alloc_layout(&self, layout: Layout) -> Result<NonNull<u8>> {
        if layout.size() == 0 {
            // SAFETY: `layout.align()` is a non-zero power of two.
            return Ok(unsafe { NonNull::new_unchecked(std::ptr::without_provenance_mut(layout.align())) });
        }
        let mut state = self.state.borrow_mut();
        if let Some(chunk) = state.chunks.last_mut() {
            if let Some(ptr) = chunk.try_alloc(layout) {
                state.allocated_bytes = state.allocated_bytes.saturating_add(layout.size());
                return Ok(ptr);
            }
        }
        let requested = layout.size().checked_add(layout.align()).ok_or_else(arena_overflow)?;
        let desired_cap = state.next_chunk_bytes.max(requested);
        let chunk = match Chunk::new(desired_cap, layout.align(), self.alloc.clone()) {
            Ok(chunk) => chunk,
            Err(_) if desired_cap > requested => Chunk::new(requested, layout.align(), self.alloc.clone())?,
            Err(error) => return Err(error),
        };
        let cap = chunk.layout.size();
        try_push(&mut state.chunks, chunk)?;
        state.chunk_bytes = state.chunk_bytes.saturating_add(cap);
        state.next_chunk_bytes = state.next_chunk_bytes.saturating_mul(2).min(64 * 1024);
        let ptr = state.chunks.last_mut().expect("chunk was just pushed")
            .try_alloc(layout)
            .ok_or_else(arena_overflow)?;
        state.allocated_bytes = state.allocated_bytes.saturating_add(layout.size());
        Ok(ptr)
    }

    /// Allocates `value` in the arena and returns a reference valid for the arena's lifetime.
    /// Values whose type needs drop are tracked and dropped in reverse order when the arena drops or resets.
    /// Owned values cannot borrow data that may be dropped before the arena.
    ///
    /// ```compile_fail
    /// use rtdb_budget::{arena::FundedArena, memory::MemoryBudget};
    ///
    /// let arena = FundedArena::from_budget(&MemoryBudget::new(1 << 20));
    /// let local = String::from("shorter lived than the arena");
    /// arena.alloc(vec![local.as_str()]).unwrap();
    /// ```
    pub fn alloc<T: 'static>(&self, value: T) -> Result<&T> {
        let ptr = self.alloc_layout(Layout::new::<T>())?.cast::<T>();
        if needs_drop::<T>() {
            let entry = DropEntry {
                ptr: ptr.as_ptr().cast::<u8>(),
                drop_fn: drop_in_place_erased::<T>,
            };
            let mut state = self.state.borrow_mut();
            if let Err(error) = try_push(&mut state.drops, entry) {
                drop(value);
                return Err(error);
            }
        }
        // SAFETY: `ptr` is properly aligned and valid for writes of `T` for the lifetime of `&self`.
        unsafe {
            ptr.as_ptr().write(value);
            Ok(&*ptr.as_ptr())
        }
    }

    /// Copies a string slice into the arena.
    pub fn alloc_str(&self, value: &str) -> Result<&str> {
        let bytes = self.alloc_slice_copy(value.as_bytes())?;
        // SAFETY: `bytes` was copied verbatim from valid UTF-8 `value`.
        Ok(unsafe { std::str::from_utf8_unchecked(bytes) })
    }

    /// Copies a `Copy` slice into the arena.
    pub fn alloc_slice_copy<T: Copy>(&self, slice: &[T]) -> Result<&[T]> {
        if slice.is_empty() {
            return Ok(&[]);
        }
        let layout = Layout::array::<T>(slice.len()).map_err(|_| arena_overflow())?;
        let ptr = self.alloc_layout(layout)?.cast::<T>();
        // SAFETY: `ptr` has room and alignment for `slice.len()` elements of `T` and does not overlap `slice`.
        unsafe {
            std::ptr::copy_nonoverlapping(slice.as_ptr(), ptr.as_ptr(), slice.len());
            Ok(std::slice::from_raw_parts(ptr.as_ptr(), slice.len()))
        }
    }

    /// Clones a slice into the arena, tracking drops when `T` needs drop.
    /// The cloned values cannot borrow data that may be dropped before the arena.
    pub fn alloc_slice_clone<T: Clone + 'static>(&self, slice: &[T]) -> Result<&[T]> {
        if slice.is_empty() {
            return Ok(&[]);
        }
        let layout = Layout::array::<T>(slice.len()).map_err(|_| arena_overflow())?;
        let ptr = self.alloc_layout(layout)?.cast::<T>();
        for (index, item) in slice.iter().enumerate() {
            // SAFETY: `index < slice.len()` stays within the allocated array.
            let slot = unsafe { ptr.as_ptr().add(index) };
            let cloned = item.clone();
            if needs_drop::<T>() {
                let entry = DropEntry {
                    ptr: slot.cast::<u8>(),
                    drop_fn: drop_in_place_erased::<T>,
                };
                let mut state = self.state.borrow_mut();
                if let Err(error) = try_push(&mut state.drops, entry) {
                    drop(cloned);
                    return Err(error);
                }
            }
            // SAFETY: `slot` is aligned and uninitialized.
            unsafe { slot.write(cloned) };
        }
        // SAFETY: all `slice.len()` elements have been initialized.
        Ok(unsafe { std::slice::from_raw_parts(ptr.as_ptr(), slice.len()) })
    }

    /// Drops all arena-allocated values in reverse order and releases all chunks back to [`Credit`].
    pub fn reset(&mut self) {
        let state = self.state.get_mut();
        while let Some(entry) = state.drops.pop() {
            // SAFETY: each entry was initialized with `T` and has not yet been dropped.
            unsafe { (entry.drop_fn)(entry.ptr) };
        }
        state.chunks.clear();
        state.allocated_bytes = 0;
        state.chunk_bytes = 0;
        state.next_chunk_bytes = DEFAULT_ARENA_CHUNK_BYTES;
    }
}

impl Drop for FundedArena {
    fn drop(&mut self) {
        self.reset();
    }
}

unsafe fn drop_in_place_erased<T>(ptr: *mut u8) {
    // SAFETY: `ptr` points to an initialized `T` allocated in this arena.
    unsafe { std::ptr::drop_in_place(ptr.cast::<T>()) };
}

fn arena_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::ALLOCATION_SIZE, "Arena allocation size exceeds addressable memory")
}

fn arena_budget_exceeded(bytes: usize, budget: &MemoryBudget) -> Anomaly {
    Anomaly::from_code(crate::errors::MEMORY_BUDGET_EXCEEDED, format!(
            "Cannot allocate {bytes} bytes in arena from budget {} with {} retained",
            budget.limit_bytes(),
            budget.used_bytes()
        ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn arena_charges_credit_and_releases_on_drop_and_reset() {
        let budget = MemoryBudget::new(8192);
        let credit = Credit::with_chunk(&budget, 0);
        {
            let mut arena = FundedArena::with_chunk_size(credit.clone(), 256);
            let text = arena.alloc_str("SELECT * FROM docs").unwrap();
            assert_eq!(text, "SELECT * FROM docs");
            let nums = arena.alloc_slice_copy(&[1u64, 2, 3, 4]).unwrap();
            assert_eq!(nums, &[1, 2, 3, 4]);
            assert!(budget.used_bytes() >= 256);
            arena.reset();
            assert_eq!(arena.allocated_bytes(), 0);
            assert_eq!(arena.chunk_bytes(), 0);
        }
        assert_eq!(credit.in_use_bytes(), 0);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn arena_refuses_allocation_when_budget_exhausted() {
        let budget = MemoryBudget::new(128);
        let credit = Credit::with_chunk(&budget, 0);
        let arena = FundedArena::with_chunk_size(credit, 64);
        let err = arena.alloc_slice_copy(&[0u8; 256]).unwrap_err();
        assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(arena.allocated_bytes(), 0);
    }

    #[test]
    fn arena_runs_destructors_in_reverse_order() {
        let budget = MemoryBudget::new(8192);
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let arena = FundedArena::from_budget(&budget);
            let _a = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            let _b = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            let _c = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            assert_eq!(drops.load(Ordering::SeqCst), 0);
        }
        assert_eq!(drops.load(Ordering::SeqCst), 3);
        assert_eq!(budget.used_bytes(), 0);
    }
}
