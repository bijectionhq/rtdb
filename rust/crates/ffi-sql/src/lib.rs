//! SQL reads over a directory of the embedded engine.
#![allow(unsafe_code)]

pub use rtdb_ffi_core::{RtdbKey, RtdbKeystore, RtdbSlice, RtdbSqlAbi};

/// The table and its directory operations live for the lifetime of the library.
#[unsafe(no_mangle)]
pub extern "C" fn rtdb_sql_v1() -> *const RtdbSqlAbi {
    rtdb_ffi_core::sql_abi()
}

#[cfg(test)]
#[test]
fn the_sql_table_carries_the_directory_abi_and_one_query_slot() {
    // SAFETY: the exported pointer names a static table.
    let abi = unsafe { &*rtdb_sql_v1() };
    assert_eq!((abi.major, abi.size), (1, size_of::<RtdbSqlAbi>()));
    assert_eq!(abi.directory.major, 1);
    assert_eq!(abi.size, std::mem::offset_of!(RtdbSqlAbi, directory) + 2 * size_of::<usize>());
}
