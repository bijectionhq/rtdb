//! CPU hints for the next element of a lookup.
#![allow(unsafe_code)]

/// Hint that the caller will soon read this element.
#[inline]
pub fn prefetch_read_l1<T>(_slot: &T) {
    // SAFETY: the reference supplies a live address and neither hint writes memory.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(core::ptr::from_ref(_slot).cast());
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: as above.
    unsafe {
        core::arch::asm!("prfm pldl1keep, [{addr}]", addr = in(reg) core::ptr::from_ref(_slot),
            options(readonly, nostack, preserves_flags));
    }
}
