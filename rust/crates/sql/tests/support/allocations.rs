//! Process-wide counters for a single-test integration binary.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicU64, Ordering},
};

struct CountingAlloc;

static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

// GlobalAlloc's default zeroing and resizing each call alloc once for the requested size.
// SAFETY: Atomic counters do not allocate or unwind. System owns every block
// and receives the original layout on allocation and release.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        // SAFETY: The caller supplied a valid nonzero layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The caller returns a live System block with its original layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

pub(super) fn snap() -> (u64, u64) {
    (ALLOC_COUNT.load(Ordering::SeqCst), ALLOC_BYTES.load(Ordering::SeqCst))
}

pub(super) fn delta(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (b.0.saturating_sub(a.0), b.1.saturating_sub(a.1))
}
