use std::alloc::Layout;
use std::cell::RefCell;
use std::ptr::NonNull;

use rtdb_value::error::{Anomaly, Result};

use crate::allocation::AllocationScope;
use crate::credit::{BudgetAlloc, Credit, FundedVec};
use crate::memory::MemoryBudget;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arena_step;

/// Minimum chunk size allocated by [`FundedArena`] when no larger allocation is requested.
pub const DEFAULT_ARENA_CHUNK_BYTES: usize = 4096;

use chunk::Chunk;

mod chunk {
    use allocator_api2::alloc::Allocator;

    use super::{ArenaState, BudgetAlloc, Layout, NonNull, Result, arena_budget_exceeded, arena_overflow, arena_step};
    use crate::credit::try_push;

    // Keep the allocation and its bump cursor private. Even arena code cannot
    // rewind a live chunk or replace the layout or allocator used by Drop.
    pub(super) struct Chunk {
        ptr: NonNull<u8>,
        layout: Layout,
        used: usize,
        alloc: BudgetAlloc,
    }

    #[forbid(unsafe_code)]
    impl Chunk {
        pub(super) fn new(size: usize, align: usize, alloc: BudgetAlloc) -> Result<Self> {
            let size = arena_step::chunk_size(size);
            let layout = Layout::from_size_align(size, arena_step::chunk_align(align)).map_err(|_| arena_overflow())?;
            let ptr = alloc.allocate(layout).map_err(|_| arena_budget_exceeded(size, alloc.budget()))?;
            Ok(Self {
                ptr: ptr.cast::<u8>(),
                layout,
                used: 0,
                alloc,
            })
        }

        pub(super) fn try_alloc(&mut self, layout: Layout) -> Option<NonNull<u8>> {
            let base = self.ptr.as_ptr() as usize;
            let (offset, end) = arena_step::place(base, self.used, layout.align() - 1, layout.size(), self.layout.size())?;
            self.used = end;
            // place bounded the entire layout by this chunk and aligned its start.
            NonNull::new(self.ptr.as_ptr().wrapping_add(offset))
        }
    }

    impl Drop for Chunk {
        fn drop(&mut self) {
            // SAFETY: new stores the base, layout and allocator together.
            // Only used changes during bumps. Drop consumes the allocation once.
            #[allow(unsafe_code)]
            unsafe { self.alloc.deallocate(self.ptr, self.layout) };
        }
    }

    #[forbid(unsafe_code)]
    impl ArenaState {
        /// Makes `chunk` the newest one.
        pub(super) fn add(&mut self, chunk: Chunk) -> Result<()> {
            let bytes = chunk.layout.size();
            try_push(&mut self.chunks, chunk)?;
            self.chunk_bytes = arena_step::counted(self.chunk_bytes, bytes);
            self.next_chunk_bytes = arena_step::chunk_after(self.next_chunk_bytes);
            Ok(())
        }
    }

    #[cfg(test)]
    #[forbid(unsafe_code)]
    mod tests {
        use super::super::{Credit, FundedArena, MemoryBudget};
        use super::*;

        #[test]
        fn aligned_bump_can_end_exactly_at_the_chunk_boundary() {
            let budget = MemoryBudget::new(128);
            let credit = Credit::with_chunk(&budget, 0);
            let mut chunk = Chunk::new(64, 32, credit.allocator()).unwrap();
            let first = chunk.try_alloc(Layout::new::<u8>()).unwrap();
            let aligned = Layout::from_size_align(32, 32).unwrap();
            assert!(chunk.try_alloc(Layout::from_size_align(33, 32).unwrap()).is_none());
            let last = chunk.try_alloc(aligned).unwrap();
            assert_eq!(last.as_ptr().addr(), first.as_ptr().addr() + 32);
            assert_eq!(chunk.used, 64);
            assert!(chunk.try_alloc(Layout::new::<u8>()).is_none());
        }

        #[test]
        fn a_refused_chunk_retries_the_layout_with_its_alignment_and_own_credit() {
            let budget = MemoryBudget::new(128);
            let arena = FundedArena::new(Credit::with_chunk(&budget, 0));
            let layout = Layout::from_size_align(33, 32).unwrap();
            let mut chunk = arena.chunk_for(layout, 256).unwrap();
            assert_eq!(chunk.layout.size(), 65);
            assert_eq!(chunk.layout.align(), 32);
            assert_eq!(budget.used_bytes(), 65);
            assert!(chunk.try_alloc(layout).is_some());
            drop(chunk);
            assert_eq!(budget.used_bytes(), 0);
            let first = arena.chunk_for(layout, 96).unwrap();
            assert_eq!(first.layout.size(), 96);
            assert_eq!(budget.used_bytes(), 96);
        }

        #[test]
        fn moving_chunks_keeps_each_allocation_with_its_own_credit() {
            let small = MemoryBudget::new(64);
            let large = MemoryBudget::new(128);
            let small_credit = Credit::with_chunk(&small, 0);
            let large_credit = Credit::with_chunk(&large, 0);
            let mut chunks = [
                Chunk::new(64, 16, small_credit.allocator()).unwrap(),
                Chunk::new(128, 64, large_credit.allocator()).unwrap(),
            ];
            assert_eq!((small.used_bytes(), large.used_bytes()), (64, 128));
            chunks.swap(0, 1);
            let [mut first, second] = chunks;
            let ptr = first.try_alloc(Layout::from_size_align(128, 64).unwrap()).unwrap();
            assert_eq!(ptr.as_ptr().addr() % 64, 0);
            drop(second);
            assert_eq!((small.used_bytes(), large.used_bytes()), (0, 128));
            drop(first);
            assert_eq!(large.used_bytes(), 0);
        }
    }
}

struct ArenaState {
    chunks: FundedVec<Chunk>,
    drops: FundedVec<values::DropEntry>,
    allocated_bytes: usize,
    chunk_bytes: usize,
    next_chunk_bytes: usize,
}

#[forbid(unsafe_code)]
impl ArenaState {
    /// Places a value of `layout` in the newest chunk, if it has room.
    fn bump(&mut self, layout: Layout) -> Option<NonNull<u8>> {
        let ptr = self.chunks.last_mut()?.try_alloc(layout)?;
        self.allocated_bytes = arena_step::counted(self.allocated_bytes, layout.size());
        Some(ptr)
    }
}

/// Credit-backed bump arena for parsers, binders and AST construction.
/// Every chunk is allocated through [`BudgetAlloc`] on the arena's [`Credit`],
/// so memory is refused before it is allocated and released on drop or reset.
pub struct FundedArena {
    credit: Credit,
    alloc: BudgetAlloc,
    state: RefCell<ArenaState>,
}

#[forbid(unsafe_code)]
impl AllocationScope {
    /// Opens a [`FundedArena`] drawing from this scope's [`Credit`].
    pub fn arena(&self) -> FundedArena {
        FundedArena::from_scope(self)
    }
}

#[forbid(unsafe_code)]
impl FundedArena {
    /// Creates an empty arena backed by `credit`.
    pub fn new(credit: Credit) -> Self {
        Self::with_chunk_size(credit, DEFAULT_ARENA_CHUNK_BYTES)
    }

    /// Creates an empty arena backed by `credit` with a custom initial chunk size.
    pub fn with_chunk_size(credit: Credit, initial_chunk_bytes: usize) -> Self {
        let alloc = credit.allocator();
        Self {
            credit,
            alloc: alloc.clone(),
            state: RefCell::new(ArenaState {
                chunks: FundedVec::new_in(alloc.clone()),
                drops: FundedVec::new_in(alloc),
                allocated_bytes: 0,
                chunk_bytes: 0,
                next_chunk_bytes: arena_step::first_chunk(initial_chunk_bytes),
            }),
        }
    }

    /// Creates an arena drawing on `scope`'s [`Credit`].
    pub fn from_scope(scope: &AllocationScope) -> Self {
        Self::new(scope.credit().clone())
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
        if let Some(address) = arena_step::empty_address(layout.size(), layout.align()) {
            return NonNull::new(std::ptr::without_provenance_mut(address)).ok_or_else(arena_overflow);
        }
        let mut state = self.state.borrow_mut();
        if let Some(ptr) = state.bump(layout) {
            return Ok(ptr);
        }
        let mut chunk = self.chunk_for(layout, state.next_chunk_bytes)?;
        let ptr = chunk.try_alloc(layout).ok_or_else(arena_overflow)?;
        state.add(chunk)?;
        state.allocated_bytes = arena_step::counted(state.allocated_bytes, layout.size());
        Ok(ptr)
    }

    /// A chunk with room for a value of `layout`: of `planned` bytes, or of what the value needs where the budget refuses more.
    fn chunk_for(&self, layout: Layout, planned: usize) -> Result<Chunk> {
        let needed = arena_step::needed(layout.size(), layout.align()).ok_or_else(arena_overflow)?;
        let wanted = arena_step::wanted(planned, needed);
        let chunk = Chunk::new(wanted, layout.align(), self.alloc.clone());
        if let Some(retry) = arena_step::retry_size(chunk.is_err(), wanted, needed) {
            return Chunk::new(retry, layout.align(), self.alloc.clone());
        }
        chunk
    }

    /// Copies a string slice into the arena.
    pub fn alloc_str(&self, value: &str) -> Result<&str> {
        let bytes = self.alloc_slice_copy(value.as_bytes())?;
        std::str::from_utf8(bytes).map_err(|_| {
            Anomaly::from_code(crate::errors::ALLOCATION_SCOPE, "Arena copy did not preserve UTF-8")
        })
    }
}

mod values {
    use std::any::Any;
    use std::mem::{MaybeUninit, needs_drop};
    use std::ptr::NonNull;

    use super::{DEFAULT_ARENA_CHUNK_BYTES, FundedArena, Layout, Result, arena_overflow};
    use crate::credit::map_reserve_error;

    /// Only alloc can record an initialized value.
    /// Reset consumes the entry before invoking drop glue.
    #[repr(transparent)]
    pub(super) struct DropEntry(NonNull<dyn Any>);

    impl FundedArena {
        fn initialize<'a, T: 'a, U: ?Sized>(
            &'a self,
            count: usize,
            init: impl FnOnce(&'a mut [MaybeUninit<T>]) -> Result<&'a U>,
        ) -> Result<&'a U> {
            #[forbid(unsafe_code)]
            let mut range = {
                let layout = Layout::array::<T>(count).map_err(|_| arena_overflow())?;
                let ptr = self.alloc_layout(layout)?.cast::<MaybeUninit<T>>();
                NonNull::slice_from_raw_parts(ptr, count)
            };
            // SAFETY: alloc_layout reserves this entire aligned range in one chunk,
            // disjoint from all earlier and later bumps until exclusive reset.
            // Empty layouts still supply a non-null aligned address. MaybeUninit
            // accepts unwritten storage and has T's size and alignment.
            #[allow(unsafe_code)]
            let slots = unsafe { range.as_mut() };
            init(slots)
        }

        /// Allocates `value` in the arena and returns a reference valid for the arena's lifetime.
        /// Values whose type needs drop are tracked and dropped in reverse order when the arena drops or resets.
        /// Owned values cannot borrow data that may be dropped before the arena.
        ///
        /// ```compile_fail
        /// use rtdb_budget::{arena::FundedArena, credit::Credit, memory::MemoryBudget};
        ///
        /// let arena = FundedArena::new(Credit::new(&MemoryBudget::new(1 << 20)));
        /// let local = String::from("shorter lived than the arena");
        /// arena.alloc(vec![local.as_str()]).unwrap();
        /// ```
        #[forbid(unsafe_code)]
        pub fn alloc<T: 'static>(&self, value: T) -> Result<&T> {
            self.initialize::<T, T>(1, |slots| {
                let slot = slots.first_mut().ok_or_else(arena_overflow)?;
                if !needs_drop::<T>() {
                    return Ok(slot.write(value));
                }
                let mut state = self.state.borrow_mut();
                state.drops.try_reserve(1).map_err(|error| map_reserve_error(error, self.credit.budget()))?;
                let initialized = slot.write(value);
                let raw = NonNull::from(&mut *initialized);
                state.drops.push(DropEntry(raw));
                Ok(initialized)
            })
        }

        /// Copies a `Copy` slice into the arena.
        #[forbid(unsafe_code)]
        pub fn alloc_slice_copy<T: Copy>(&self, slice: &[T]) -> Result<&[T]> {
            self.initialize::<T, [T]>(slice.len(), |slots| Ok(slots.write_copy_of_slice(slice)))
        }

        /// Drops all arena-allocated values in reverse order and releases all chunks back to [`crate::credit::Credit`].
        pub fn reset(&mut self) {
            let state = self.state.get_mut();
            while let Some(DropEntry(entry)) = state.drops.pop() {
                // SAFETY: alloc recorded the pointer only after initializing T.
                // Exclusive access ends all loans, pop consumes this entry once,
                // and the chunks stay live while the vtable dispatches T's drop glue.
                #[allow(unsafe_code)]
                unsafe { std::ptr::drop_in_place(entry.as_ptr()) };
            }
            state.chunks.clear();
            state.allocated_bytes = 0;
            state.chunk_bytes = 0;
            state.next_chunk_bytes = DEFAULT_ARENA_CHUNK_BYTES;
        }
    }
}

#[forbid(unsafe_code)]
impl Drop for FundedArena {
    fn drop(&mut self) {
        self.reset();
    }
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
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

    use super::*;

    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn only_empty_layouts_need_no_storage_and_keep_their_alignment() {
        let budget = MemoryBudget::new(0);
        let arena = FundedArena::new(Credit::with_chunk(&budget, 0));
        for align in [1, 16, 4096] {
            let ptr = arena.alloc_layout(Layout::from_size_align(0, align).unwrap()).unwrap();
            assert_eq!(ptr.as_ptr().addr(), align);
            assert!(arena.alloc_layout(Layout::from_size_align(1, align).unwrap()).is_err());
        }
        assert_eq!((arena.allocated_bytes(), arena.chunk_bytes(), budget.used_bytes()), (0, 0, 0));
    }

    #[test]
    fn arena_strings_keep_their_own_utf8_bytes_across_chunk_growth() {
        let budget = MemoryBudget::new(8192);
        let arena = FundedArena::with_chunk_size(Credit::with_chunk(&budget, 0), 64);
        assert_eq!(arena.alloc_str("").unwrap(), "");
        assert_eq!(arena.allocated_bytes(), 0);
        let mut source = String::from("π\0東京🦀");
        let text = arena.alloc_str(&source).unwrap();
        assert_eq!(arena.allocated_bytes(), source.len());
        source.clear();
        arena.alloc_slice_copy(&[0_u8; 128]).unwrap();
        assert_eq!(text, "π\0東京🦀");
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
    fn aligned_slice_and_neighboring_values_keep_disjoint_storage() {
        #[repr(align(64))]
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        struct Aligned(u8);

        let budget = MemoryBudget::new(8192);
        let arena = FundedArena::with_chunk_size(Credit::with_chunk(&budget, 0), 512);
        let first = arena.alloc(1_u8).unwrap();
        let copies = arena.alloc_slice_copy(&[Aligned(2), Aligned(3)]).unwrap();
        let last = arena.alloc(4_u8).unwrap();
        assert!(copies.as_ptr().is_aligned());
        assert_eq!(copies, &[Aligned(2), Aligned(3)]);
        assert_eq!((*first, *last), (1, 4));
        assert_eq!(arena.allocated_bytes(), 2 + 2 * size_of::<Aligned>());
    }

    #[test]
    fn zero_sized_values_and_copies_keep_alignment_and_length_without_storage() {
        #[repr(align(4096))]
        #[derive(Clone, Copy)]
        struct Aligned;

        let budget = MemoryBudget::new(0);
        let arena = FundedArena::new(Credit::new(&budget));
        let value = arena.alloc(Aligned).unwrap();
        let copies = arena.alloc_slice_copy(&[Aligned; 7]).unwrap();
        assert!(std::ptr::from_ref(value).is_aligned());
        assert!(copies.as_ptr().is_aligned());
        assert_eq!(copies.len(), 7);
        assert!(arena.alloc_slice_copy::<u32>(&[]).unwrap().is_empty());
        assert_eq!((arena.allocated_bytes(), arena.chunk_bytes(), budget.used_bytes()), (0, 0, 0));
    }

    #[test]
    fn refusing_drop_storage_drops_the_input_once_and_leaves_no_entry() {
        let budget = MemoryBudget::new(8192);
        let mut arena = FundedArena::with_chunk_size(Credit::with_chunk(&budget, 0), 256);
        arena.alloc(1_u8).unwrap();
        let held = budget.reserve(budget.limit_bytes() - budget.used_bytes()).unwrap();
        let drops = Arc::new(AtomicUsize::new(0));
        assert!(arena.alloc(DropCounter(Arc::clone(&drops))).is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(arena.state.borrow().drops.is_empty());
        drop(held);
        arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        arena.reset();
        assert_eq!(drops.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn arena_runs_destructors_in_reverse_order() {
        use std::rc::Rc;

        struct Record<const ID: usize>(Rc<RefCell<Vec<usize>>>);
        impl<const ID: usize> Drop for Record<ID> {
            fn drop(&mut self) { self.0.borrow_mut().push(ID); }
        }

        let budget = MemoryBudget::new(8192);
        let mut arena = FundedArena::new(Credit::new(&budget));
        let order = Rc::new(RefCell::new(Vec::new()));
        arena.alloc(Record::<1>(Rc::clone(&order))).unwrap();
        arena.alloc(Record::<2>(Rc::clone(&order))).unwrap();
        arena.alloc(Record::<3>(Rc::clone(&order))).unwrap();
        assert!(order.borrow().is_empty());
        arena.reset();
        assert_eq!(*order.borrow(), [3, 2, 1]);
        drop(arena);
        assert_eq!(*order.borrow(), [3, 2, 1]);
    }

    #[test]
    #[cfg(panic = "unwind")]
    fn reset_consumes_a_panicking_destructor_before_resuming_the_remaining_drops() {
        struct PanicOnce(Arc<AtomicUsize>);

        impl Drop for PanicOnce {
            fn drop(&mut self) {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("interrupted reset");
                }
            }
        }

        let budget = MemoryBudget::new(8192);
        let mut arena = FundedArena::with_chunk_size(Credit::with_chunk(&budget, 0), 64);
        let earlier = Arc::new(AtomicUsize::new(0));
        let interrupted = Arc::new(AtomicUsize::new(0));
        arena.alloc(DropCounter(Arc::clone(&earlier))).unwrap();
        arena.alloc_slice_copy(&[0_u8; 128]).unwrap();
        arena.alloc(PanicOnce(Arc::clone(&interrupted))).unwrap();
        let bytes = arena.chunk_bytes();

        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| arena.reset())).is_err());
        assert_eq!(interrupted.load(Ordering::SeqCst), 1);
        assert_eq!(earlier.load(Ordering::SeqCst), 0);
        assert_eq!(arena.chunk_bytes(), bytes);
        assert_eq!(arena.state.borrow().drops.len(), 1);

        arena.reset();
        assert_eq!(arena.chunk_bytes(), 0);
        drop(arena);
        assert_eq!(interrupted.load(Ordering::SeqCst), 1);
        assert_eq!(earlier.load(Ordering::SeqCst), 1);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn arena_runs_destructors_on_drop() {
        let budget = MemoryBudget::new(8192);
        let drops = Arc::new(AtomicUsize::new(0));
        {
            let arena = FundedArena::with_chunk_size(Credit::with_chunk(&budget, 0), 64);
            let first = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            let copies = arena.alloc_slice_copy(&[1_u32, 2, 3]).unwrap();
            arena.alloc_slice_copy(&[0_u8; 128]).unwrap();
            let _b = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            let _c = arena.alloc(DropCounter(Arc::clone(&drops))).unwrap();
            assert!(Arc::ptr_eq(&first.0, &drops));
            assert_eq!(copies, &[1, 2, 3]);
            assert_eq!(drops.load(Ordering::SeqCst), 0);
        }
        assert_eq!(drops.load(Ordering::SeqCst), 3);
        assert_eq!(budget.used_bytes(), 0);
    }
}
