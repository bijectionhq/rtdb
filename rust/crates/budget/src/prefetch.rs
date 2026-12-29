//! CPU hints for the next element of a lookup.
#![cfg_attr(not(any(target_arch = "x86_64", target_arch = "aarch64")), forbid(unsafe_code))]

/// Hint that the caller will soon read this element.
#[inline]
pub fn prefetch_read_l1<T>(_slot: &T) {
    #[cfg(target_arch = "x86_64")]
    #[allow(unsafe_code)]
    // SAFETY: x86-64 includes SSE and the hint takes the reference's address without writing to it.
    unsafe {
        use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(core::ptr::from_ref(_slot).cast());
    }
    #[cfg(target_arch = "aarch64")]
    #[allow(unsafe_code)]
    // SAFETY: PRFM takes the reference's address as a hint and changes neither memory, flags nor stack.
    unsafe {
        core::arch::asm!("prfm pldl1keep, [{addr}]", addr = in(reg) core::ptr::from_ref(_slot),
            options(readonly, nostack, preserves_flags));
    }
}
