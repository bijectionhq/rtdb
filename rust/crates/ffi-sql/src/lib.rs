//! SQL reads over a directory of the embedded engine.
#![deny(unsafe_code)]

pub use rtdb_ffi_core::{RtdbKey, RtdbKeystore, RtdbSlice, RtdbSqlAbi};

/// The table and its directory operations live for the lifetime of the library.
// SAFETY: this crate alone defines the SQL entry point declared by rtdb_sql.h.
#[allow(unsafe_code)]
#[unsafe(no_mangle)]
pub extern "C" fn rtdb_sql_v1() -> *const RtdbSqlAbi {
    #[forbid(unsafe_code)]
    {
        rtdb_ffi_core::sql_abi()
    }
}

#[cfg(test)]
#[test]
#[forbid(unsafe_code)]
fn the_sql_table_carries_the_directory_abi_and_one_query_slot() {
    let abi = rtdb_ffi_core::sql_abi();
    assert_eq!(rtdb_sql_v1(), std::ptr::from_ref(abi));
    assert_eq!((abi.major, abi.size), (1, size_of::<RtdbSqlAbi>()));
    assert_eq!(abi.directory.major, 1);
    assert_eq!(abi.size, std::mem::offset_of!(RtdbSqlAbi, directory) + 2 * size_of::<usize>());
}
