//! A single exported C table. The handle registry and ownership rules live in the shared ABI implementation.
#![deny(unsafe_code)]

pub use rtdb_ffi_core::{RtdbEmbeddedAbi, RtdbKey, RtdbKeystore, RtdbSlice};

/// The table lives for the lifetime of the library.
// SAFETY: this crate alone defines the directory entry point declared by rtdb_embedded.h.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn rtdb_embedded_v1() -> *const RtdbEmbeddedAbi {
    rtdb_ffi_core::embedded_abi()
}

#[cfg(test)]
#[test]
fn the_directory_header_names_every_slot_in_order() {
    let table = rtdb_embedded_v1();
    assert_eq!(table, rtdb_embedded_v1());
    assert_eq!(table, rtdb_ffi_core::embedded_abi());
    // SAFETY: this library returns its static table.
    #[allow(unsafe_code)]
    let abi = unsafe { &*table };
    let start = std::mem::offset_of!(RtdbEmbeddedAbi, retain);
    assert_eq!((abi.major, abi.size), (1, size_of::<RtdbEmbeddedAbi>()));
    assert_eq!(abi.size, start + 19 * size_of::<usize>());
    let header = include_str!("../../ffi-core/include/rtdb_embedded.h");
    let declared: Vec<_> = header.lines().filter_map(|line| line.split_once("int32_t (*"))
        .map(|(_, rest)| rest.split_once(')').unwrap().0).collect();
    let source = include_str!("../../ffi-core/src/lib.rs");
    let body = source.split_once("pub struct RtdbEmbeddedAbi {").unwrap().1.split_once("\n}").unwrap().0;
    let slots: Vec<_> = body.lines().filter(|line| line.contains(": unsafe extern \"C\" fn("))
        .map(|line| line.trim().strip_prefix("pub ").unwrap().split_once(':').unwrap().0).collect();
    assert_eq!(slots.len(), 19);
    assert_eq!(declared, slots);
}
