//! A single exported C table. The handle registry and ownership rules live in the shared ABI implementation.
#![deny(unsafe_code)]

pub use rtdb_ffi_core::{RtdbAbi, RtdbKey, RtdbKeystore, RtdbSlice};

/// The table lives for the lifetime of the library.
// SAFETY: this crate alone defines the ephemeral entry point declared by rtdb.h.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn rtdb_abi_v8() -> *const RtdbAbi {
    rtdb_ffi_core::ephemeral_abi()
}

#[cfg(test)]
#[test]
fn the_ephemeral_artifact_exports_the_complete_table() {
    let table = rtdb_abi_v8();
    assert_eq!(table, rtdb_ffi_core::ephemeral_abi());
    // SAFETY: this library returns its static table.
    #[allow(unsafe_code)]
    let abi = unsafe { &*table };
    assert_eq!((abi.major, abi.size), (8, size_of::<RtdbAbi>()));
    assert_eq!(abi.size, std::mem::offset_of!(RtdbAbi, retain) + 35 * size_of::<usize>());
}
