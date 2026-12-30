//! CPU hints for the next element of a lookup.
#![cfg_attr(not(any(target_arch = "x86_64", target_arch = "aarch64")), forbid(unsafe_code))]

#[cfg(target_arch = "x86_64")]
use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};

/// Hint that the caller will soon read this element.
#[inline]
pub fn prefetch_read_l1<T>(_slot: &T) {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    #[forbid(unsafe_code)]
    let address = core::ptr::from_ref(_slot).cast::<i8>();

    #[cfg(target_arch = "x86_64")]
    #[allow(unsafe_code)]
    // SAFETY: x86-64 includes SSE and the hint takes the reference's address without writing to it.
    unsafe {
        _mm_prefetch::<_MM_HINT_T0>(address);
    }
    #[cfg(target_arch = "aarch64")]
    #[allow(unsafe_code)]
    // SAFETY: PRFM takes the reference's address as a hint and changes neither memory, flags nor stack.
    unsafe {
        core::arch::asm!("prfm pldl1keep, [{addr}]", addr = in(reg) address,
            options(readonly, nostack, preserves_flags));
    }
}

#[cfg(test)]
#[test]
#[forbid(unsafe_code)]
fn read_hint_accepts_zero_sized_values_and_preserves_interior_mutable_storage() {
    let slot = std::cell::Cell::new(0x5au8);
    prefetch_read_l1(&());
    prefetch_read_l1(&slot);
    assert_eq!(slot.get(), 0x5a);
}
